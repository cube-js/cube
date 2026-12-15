use anyhow::Result;
use clap::Subcommand;
use reqwest::StatusCode;

use crate::client::{ApiError, Client};
use crate::{output, util, Ctx};

#[derive(clap::Args)]
pub struct Args {
    #[command(subcommand)]
    cmd: Cmd,
}

#[derive(Subcommand)]
enum Cmd {
    /// SCIM v2 users
    Users {
        #[command(subcommand)]
        cmd: ResourceCmd,
    },
    /// SCIM v2 groups
    Groups {
        #[command(subcommand)]
        cmd: ResourceCmd,
    },
    /// Show SCIM resource types
    ResourceTypes,
    /// Show SCIM schemas
    Schemas,
    /// Show the SCIM service provider config
    ServiceProviderConfig,
}

#[derive(Subcommand)]
enum ResourceCmd {
    /// List resources
    #[command(alias = "ls")]
    List {
        /// SCIM filter expression
        #[arg(long)]
        filter: Option<String>,
        /// Start index
        #[arg(long)]
        start_index: Option<u64>,
        /// Count
        #[arg(long)]
        count: Option<u64>,
    },
    /// Show a resource
    Get {
        /// Resource id
        id: String,
    },
    /// Create a resource (SCIM JSON body)
    Create {
        /// Request body as JSON (inline, @file, or - for stdin)
        #[arg(long, short = 'd')]
        data: String,
    },
    /// Patch a resource (SCIM PatchOp JSON body)
    Patch {
        /// Resource id
        id: String,
        /// Request body as JSON (inline, @file, or - for stdin)
        #[arg(long, short = 'd')]
        data: String,
    },
    /// Replace a resource (SCIM JSON body)
    Replace {
        /// Resource id
        id: String,
        /// Request body as JSON (inline, @file, or - for stdin)
        #[arg(long, short = 'd')]
        data: String,
    },
    /// Delete a resource
    #[command(alias = "rm")]
    Delete {
        /// Resource id
        id: String,
    },
}

async fn resource(base: &str, cmd: ResourceCmd, api: &Client) -> Result<()> {
    match cmd {
        ResourceCmd::List {
            filter,
            start_index,
            count,
        } => {
            let mut query = Vec::new();
            util::push(&mut query, "filter", &filter);
            util::push(&mut query, "startIndex", &start_index);
            util::push(&mut query, "count", &count);
            let res = api.get(base, &query).await?;
            output::print_json(&res);
        }
        ResourceCmd::Get { id } => {
            let res = api.get(&format!("{base}/{id}"), &Vec::new()).await?;
            output::print_json(&res);
        }
        ResourceCmd::Create { data } => {
            let body = util::parse_data(Some(&data))?;
            let res = api.post(base, Some(&util::body(body))).await?;
            output::print_json(&res);
        }
        ResourceCmd::Patch { id, data } => {
            let body = util::parse_data(Some(&data))?;
            let res = api
                .patch(&format!("{base}/{id}"), Some(&util::body(body)))
                .await?;
            output::print_json(&res);
        }
        ResourceCmd::Replace { id, data } => {
            let body = util::parse_data(Some(&data))?;
            let res = api
                .put(&format!("{base}/{id}"), Some(&util::body(body)))
                .await?;
            output::print_json(&res);
        }
        ResourceCmd::Delete { id } => {
            api.delete(&format!("{base}/{id}"), None).await?;
            output::success(&format!("Deleted {id}"));
        }
    }
    Ok(())
}

/// The server reads every SCIM credential as an API key, so a `cube login` session or
/// another token is refused with a 401 that never names the real cause.
const API_KEY_HINT: &str = "SCIM takes an API key: pass --token sk-... or set CUBE_API_KEY";

pub async fn command(args: Args, ctx: &Ctx) -> Result<()> {
    let api = ctx.api()?;
    let result = run(args, &api).await;
    if api.uses_api_key() {
        return result;
    }
    result.map_err(with_api_key_hint)
}

/// Puts [`API_KEY_HINT`] on a 401 for a credential that isn't an API key, in place of
/// the login hint: logging in again can't make SCIM accept a session.
fn with_api_key_hint(mut err: anyhow::Error) -> anyhow::Error {
    if let Some(api) = err.downcast_mut::<ApiError>() {
        if api.status == StatusCode::UNAUTHORIZED {
            api.credential_rejected = false;
            api.detail = if util::is_blank(&api.detail) {
                format!("{API_KEY_HINT}.")
            } else {
                format!(
                    "{}. {API_KEY_HINT}.",
                    api.detail.trim_end().trim_end_matches('.')
                )
            };
        }
    }
    err
}

async fn run(args: Args, api: &Client) -> Result<()> {
    match args.cmd {
        Cmd::Users { cmd } => resource("/api/scim/v2/Users", cmd, api).await,
        Cmd::Groups { cmd } => resource("/api/scim/v2/Groups", cmd, api).await,
        Cmd::ResourceTypes => {
            let res = api.get("/api/scim/v2/ResourceTypes", &Vec::new()).await?;
            output::print_json(&res);
            Ok(())
        }
        Cmd::Schemas => {
            let res = api.get("/api/scim/v2/Schemas", &Vec::new()).await?;
            output::print_json(&res);
            Ok(())
        }
        Cmd::ServiceProviderConfig => {
            let res = api
                .get("/api/scim/v2/ServiceProviderConfig", &Vec::new())
                .await?;
            output::print_json(&res);
            Ok(())
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use reqwest::Method;

    fn unauthorized(detail: &str, credential_rejected: bool) -> anyhow::Error {
        anyhow::Error::new(ApiError {
            status: StatusCode::UNAUTHORIZED,
            method: Method::GET,
            path: "/api/scim/v2/Users".to_string(),
            detail: detail.to_string(),
            credential_rejected,
        })
    }

    #[test]
    fn a_refused_session_is_told_scim_takes_an_api_key() {
        let err = with_api_key_hint(unauthorized("Invalid API key.", false));
        assert_eq!(
            err.to_string(),
            "unauthorized (401): Invalid API key. SCIM takes an API key: pass --token sk-... \
             or set CUBE_API_KEY."
        );

        let err = with_api_key_hint(unauthorized("", false));
        assert_eq!(
            err.to_string(),
            "unauthorized (401): SCIM takes an API key: pass --token sk-... or set CUBE_API_KEY."
        );
    }

    #[test]
    fn an_expired_session_is_not_sent_to_log_in_again() {
        let err = with_api_key_hint(unauthorized("Unauthorized", true));
        assert_eq!(
            err.to_string(),
            "unauthorized (401): Unauthorized. SCIM takes an API key: pass --token sk-... \
             or set CUBE_API_KEY."
        );
    }

    #[test]
    fn other_statuses_are_left_alone() {
        let err = with_api_key_hint(anyhow::Error::new(ApiError {
            status: StatusCode::FORBIDDEN,
            method: Method::GET,
            path: "/api/scim/v2/Users".to_string(),
            detail: "SCIM API requires administrator privileges".to_string(),
            credential_rejected: false,
        }));
        assert_eq!(
            err.to_string(),
            "forbidden (403): SCIM API requires administrator privileges"
        );
    }
}
