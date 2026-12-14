use anyhow::Result;
use clap::Subcommand;

use crate::{output, util, Ctx};

#[derive(clap::Args)]
pub struct Args {
    #[command(subcommand)]
    cmd: Cmd,
}

#[derive(Subcommand)]
enum Cmd {
    /// Show GitHub link/install state and browser URLs to complete setup
    Status,
    /// List the user's GitHub App installations
    #[command(alias = "ls")]
    Installations {
        #[command(flatten)]
        page: Page,
    },
    /// List repositories available to an installation
    #[command(alias = "repositories")]
    Repos {
        /// GitHub App installation id (see `cube github installations`)
        installation: i64,
        #[command(flatten)]
        page: Page,
    },
    /// List branches of a repository
    Branches {
        /// Repository as owner/repo, e.g. cube-js/cube
        repo: String,
        /// GitHub App installation id the repository belongs to
        #[arg(long)]
        installation: i64,
        #[command(flatten)]
        page: Page,
    },
    /// Connect a deployment to a GitHub repo: clones it into the
    /// deployment's git storage and triggers the first build
    Connect {
        /// Deployment id
        deployment: i64,
        /// Repository name, e.g. cube (an owner/repo form is also
        /// accepted; the owner is implied by the installation)
        repo: String,
        /// GitHub App installation id the repository belongs to
        #[arg(long)]
        installation: i64,
        /// Branch to import (defaults to the repository's default branch)
        #[arg(long)]
        branch: Option<String>,
        /// Extra request body fields as JSON (inline, @file, or - for stdin)
        #[arg(long, short = 'd')]
        data: Option<String>,
    },
}

/// Cursor pagination shared by the three GitHub list commands.
#[derive(clap::Args)]
struct Page {
    /// Page size for cursor-based pagination
    #[arg(long)]
    first: Option<u64>,
    /// Cursor for the next page (from a previous pageInfo.endCursor)
    #[arg(long)]
    after: Option<String>,
}

impl Page {
    fn query(&self) -> crate::client::Query {
        let mut query = Vec::new();
        util::push(&mut query, "first", &self.first);
        util::push(&mut query, "after", &self.after);
        query
    }
}

/// Split an `owner/repo` argument into its two parts.
fn split_repo(repo: &str) -> Result<(&str, &str)> {
    repo.split_once('/')
        .filter(|(owner, name)| !owner.is_empty() && !name.is_empty() && !name.contains('/'))
        .ok_or_else(|| anyhow::anyhow!("repository must be in owner/repo form, got `{repo}`"))
}

/// Request body of `github connect`. Keys from `--data` win over the options.
fn connect_body(
    installation: i64,
    repo: &str,
    branch: &Option<String>,
    data: Option<&str>,
) -> Result<serde_json::Map<String, serde_json::Value>> {
    // Accept either a plain repo name or owner/repo; the owner is
    // implied by the installation, so only the name is sent.
    let name = match repo.rsplit_once('/') {
        Some((_, name)) => name,
        None => repo,
    };
    let mut body = serde_json::Map::new();
    body.insert("installationId".into(), serde_json::json!(installation));
    body.insert("name".into(), serde_json::json!(name));
    // The endpoint reads the branch to import only from `deployBranchName`, and its
    // body whitelist drops any other key. A blank value imports the default branch.
    if let Some(branch) = util::requested_branch(branch) {
        body.insert("deployBranchName".into(), serde_json::json!(branch));
    }
    for (k, v) in util::parse_data(data)? {
        body.insert(k, v);
    }
    Ok(body)
}

pub async fn command(args: Args, ctx: &Ctx) -> Result<()> {
    let api = ctx.api()?;
    match args.cmd {
        Cmd::Status => {
            let res = api.get("/api/v1/github/status", &Vec::new()).await?;
            output::print_json(&res);
        }
        Cmd::Installations { page } => {
            let res = api
                .get("/api/v1/github/installations", &page.query())
                .await?;
            output::print_list(
                ctx.json,
                &res,
                &[("INSTALLATION", "installationId"), ("ACCOUNT", "login")],
            );
        }
        Cmd::Repos { installation, page } => {
            let res = api
                .get(
                    &format!("/api/v1/github/installations/{installation}/repositories"),
                    &page.query(),
                )
                .await?;
            output::print_list(ctx.json, &res, &[("NAME", "name"), ("URL", "htmlUrl")]);
        }
        Cmd::Branches {
            repo,
            installation,
            page,
        } => {
            let (owner, name) = split_repo(&repo)?;
            let mut query = page.query();
            query.push(("installationId".to_string(), installation.to_string()));
            let res = api
                .get(
                    &format!("/api/v1/github/repositories/{owner}/{name}/branches"),
                    &query,
                )
                .await?;
            output::print_list(
                ctx.json,
                &res,
                &[("BRANCH", "name"), ("DEFAULT", "isDefault")],
            );
        }
        Cmd::Connect {
            deployment,
            repo,
            installation,
            branch,
            data,
        } => {
            let body = connect_body(installation, &repo, &branch, data.as_deref())?;
            let res = api
                .post(
                    &format!("/build/api/v1/deployments/{deployment}/github/connect"),
                    Some(&util::body(body)),
                )
                .await?;
            output::print_json(&res);
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn body(branch: Option<&str>, data: Option<&str>) -> serde_json::Value {
        let branch = branch.map(str::to_string);
        serde_json::Value::Object(connect_body(42, "acme/analytics", &branch, data).unwrap())
    }

    #[test]
    fn connect_sends_branch_as_deploy_branch_name() {
        assert_eq!(
            body(Some("dev"), None),
            json!({"installationId": 42, "name": "analytics", "deployBranchName": "dev"})
        );
    }

    #[test]
    fn connect_without_a_branch_leaves_it_to_the_server() {
        let expected = json!({"installationId": 42, "name": "analytics"});
        assert_eq!(body(None, None), expected);
        assert_eq!(body(Some("  "), None), expected);
    }

    #[test]
    fn connect_data_wins_over_branch() {
        assert_eq!(
            body(
                Some("dev"),
                Some(r#"{"deployBranchName":"main","deployProjectRoot":"cube"}"#)
            ),
            json!({
                "installationId": 42,
                "name": "analytics",
                "deployBranchName": "main",
                "deployProjectRoot": "cube"
            })
        );
    }
}
