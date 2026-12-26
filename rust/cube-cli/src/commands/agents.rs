use anyhow::{Context, Result};
use clap::Subcommand;
use serde_json::Value;

use crate::{output, util, Ctx};

#[derive(clap::Args)]
pub struct Args {
    #[command(subcommand)]
    cmd: Cmd,
}

#[derive(Subcommand)]
enum Cmd {
    /// List agents of a deployment
    #[command(alias = "ls")]
    List {
        /// Deployment id
        deployment: i64,
        /// Allow embedding
        #[arg(long)]
        allow_embedding: Option<bool>,
    },
    /// List agent skills of a deployment
    Skills {
        /// Deployment id
        deployment: i64,
        /// Space
        #[arg(long)]
        space: Option<String>,
        /// Branch name (defaults to the deployment default branch)
        #[arg(long)]
        branch: Option<String>,
    },
}

pub async fn command(args: Args, ctx: &Ctx) -> Result<()> {
    let api = ctx.api()?;
    match args.cmd {
        Cmd::List {
            deployment,
            allow_embedding,
        } => {
            let mut query = Vec::new();
            util::push(&mut query, "allowEmbedding", &allow_embedding);
            let res = api
                .get(&format!("/api/v1/deployments/{deployment}/agents"), &query)
                .await?;
            output::print_list(
                ctx.json,
                &res,
                &[
                    ("ID", "id"),
                    ("NAME", "name"),
                    ("CONFIG", "agentConfigName"),
                    ("SPACE", "agentSpace.name"),
                ],
            );
        }
        Cmd::Skills {
            deployment,
            space,
            branch,
        } => {
            let mut query = Vec::new();
            util::push(&mut query, "space", &space);
            util::push(&mut query, "branchName", &branch);
            let res = api
                .get(
                    &format!("/api/v1/deployments/{deployment}/agent-skills"),
                    &query,
                )
                .await?;
            if ctx.json {
                output::print_json(&res);
            } else {
                let (headers, rows) = skills_table(&res)?;
                output::table(&headers, rows);
            }
        }
    }
    Ok(())
}

const SKILL_COLUMNS: &[(&str, &str)] = &[
    ("NAME", "name"),
    ("TITLE", "title"),
    ("SOURCE", "source"),
    ("DESCRIPTION", "description"),
];

/// The catalog comes as `{skills: [...]}`, not the usual `items` envelope. A response
/// without it is an error, not an empty catalog. Descriptions are free text, so each
/// cell is bounded to one line.
fn skills_table(res: &Value) -> Result<(Vec<&'static str>, Vec<Vec<String>>)> {
    let headers = SKILL_COLUMNS.iter().map(|(header, _)| *header).collect();
    let skills = res
        .get("skills")
        .and_then(Value::as_array)
        .context("unexpected response: no `skills` list")?;
    let rows = skills
        .iter()
        .map(|skill| {
            SKILL_COLUMNS
                .iter()
                .map(|(_, path)| util::one_cell(&output::field(skill, path)))
                .collect()
        })
        .collect();
    Ok((headers, rows))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn skills_table_has_one_row_per_skill() {
        let res = json!({ "skills": [
            {
                "name": "churn-review",
                "title": "Churn review",
                "description": "Reviews churn\nby segment",
                "source": "deployment",
            },
            { "name": "build-dashboard", "title": "Build dashboard", "description": "Builds one", "source": "system" },
        ]});
        let (headers, rows) = skills_table(&res).unwrap();
        assert_eq!(headers, ["NAME", "TITLE", "SOURCE", "DESCRIPTION"]);
        assert_eq!(
            rows,
            [
                [
                    "churn-review",
                    "Churn review",
                    "deployment",
                    "Reviews churn by segment"
                ],
                ["build-dashboard", "Build dashboard", "system", "Builds one"],
            ]
        );
    }

    #[test]
    fn skills_table_is_empty_only_for_an_empty_catalog() {
        assert!(skills_table(&json!({ "skills": [] })).unwrap().1.is_empty());
        assert!(skills_table(&json!({})).is_err());
        assert!(skills_table(&json!({ "items": [{ "name": "x" }] })).is_err());
    }
}
