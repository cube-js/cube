use anyhow::Result;
use clap::Subcommand;
use serde_json::json;

use crate::{output, util, Ctx};

#[derive(clap::Args)]
pub struct Args {
    #[command(subcommand)]
    cmd: Cmd,
}

#[derive(Subcommand)]
enum Cmd {
    /// Show user and group policies for a resource
    Get {
        /// Resource type: Folder, Workbook or Report
        #[arg(long)]
        resource_type: String,
        /// Resource id
        #[arg(long)]
        resource_id: i64,
    },
    /// Set (or clear) a user's or General access policy on a resource
    SetUser {
        /// Resource type: Folder, Workbook or Report
        #[arg(long)]
        resource_type: String,
        /// Resource id
        #[arg(long)]
        resource_id: i64,
        /// User id; required unless --general-access is given
        #[arg(
            long,
            required_unless_present = "general_access",
            conflicts_with = "general_access"
        )]
        user: Option<i64>,
        /// Set General access, which applies to every user in the organization, instead of one user's access
        #[arg(long)]
        general_access: bool,
        /// Action to grant: FolderRead, FolderEdit or FolderManage on a folder;
        /// WorkbookRead, WorkbookEdit or WorkbookManage on a workbook; ReportRead,
        /// ReportEdit or ReportManage on a report. Omit it to clear the policy
        #[arg(long)]
        action: Option<String>,
    },
    /// Set (or clear) a group's policy on a resource
    SetGroup {
        /// Resource type: Folder, Workbook or Report
        #[arg(long)]
        resource_type: String,
        /// Resource id
        #[arg(long)]
        resource_id: i64,
        /// Group id
        #[arg(long)]
        group: i64,
        /// Action to grant: FolderRead, FolderEdit or FolderManage on a folder;
        /// WorkbookRead, WorkbookEdit or WorkbookManage on a workbook; ReportRead,
        /// ReportEdit or ReportManage on a report. Omit it to clear the policy
        #[arg(long)]
        action: Option<String>,
    },
}

/// `userId` is always sent: `None` (from `--general-access`) becomes `null`,
/// which the API reads as General access.
fn user_policy_body(
    resource_type: String,
    resource_id: i64,
    user: Option<i64>,
    action: Option<String>,
) -> serde_json::Map<String, serde_json::Value> {
    let mut body = serde_json::Map::new();
    body.insert("resourceType".to_string(), json!(resource_type));
    body.insert("resourceId".to_string(), json!(resource_id));
    body.insert("userId".to_string(), json!(user));
    util::set(&mut body, "action", &action);
    body
}

pub async fn command(args: Args, ctx: &Ctx) -> Result<()> {
    let api = ctx.api()?;
    match args.cmd {
        Cmd::Get {
            resource_type,
            resource_id,
        } => {
            let query = vec![
                ("resourceType".to_string(), resource_type),
                ("resourceId".to_string(), resource_id.to_string()),
            ];
            let res = api.get("/api/v1/resource-policies/", &query).await?;
            output::print_json(&res);
        }
        Cmd::SetUser {
            resource_type,
            resource_id,
            user,
            general_access: _,
            action,
        } => {
            let body = user_policy_body(resource_type, resource_id, user, action);
            api.put("/api/v1/resource-policies/user", Some(&util::body(body)))
                .await?;
            output::success("Updated user policy");
        }
        Cmd::SetGroup {
            resource_type,
            resource_id,
            group,
            action,
        } => {
            let mut body = serde_json::Map::new();
            body.insert("resourceType".to_string(), json!(resource_type));
            body.insert("resourceId".to_string(), json!(resource_id));
            body.insert("groupId".to_string(), json!(group));
            util::set(&mut body, "action", &action);
            api.put("/api/v1/resource-policies/group", Some(&util::body(body)))
                .await?;
            output::success("Updated group policy");
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use clap::Parser as _;

    fn parse(args: &[&str]) -> Result<crate::Cli, clap::Error> {
        let base = [
            "cube",
            "policies",
            "set-user",
            "--resource-type",
            "Folder",
            "--resource-id",
            "1",
        ];
        crate::Cli::try_parse_from(base.iter().chain(args))
    }

    fn body(args: &[&str]) -> serde_json::Value {
        match parse(args).unwrap().command {
            Some(crate::Command::Policies(Args {
                cmd:
                    Cmd::SetUser {
                        resource_type,
                        resource_id,
                        user,
                        action,
                        ..
                    },
            })) => serde_json::Value::Object(user_policy_body(
                resource_type,
                resource_id,
                user,
                action,
            )),
            _ => panic!("not policies set-user"),
        }
    }

    #[test]
    fn set_user_needs_a_user_or_general_access() {
        let missing = parse(&["--action", "FolderRead"]).err().expect("must fail");
        assert_eq!(
            missing.kind(),
            clap::error::ErrorKind::MissingRequiredArgument
        );

        let both = parse(&["--user", "7", "--general-access"])
            .err()
            .expect("must fail");
        assert_eq!(both.kind(), clap::error::ErrorKind::ArgumentConflict);
    }

    #[test]
    fn set_user_always_sends_user_id() {
        assert_eq!(
            body(&["--user", "7", "--action", "FolderRead"]),
            json!({"resourceType": "Folder", "resourceId": 1, "userId": 7, "action": "FolderRead"})
        );
        assert_eq!(
            body(&["--general-access", "--action", "FolderRead"]),
            json!({"resourceType": "Folder", "resourceId": 1, "userId": null, "action": "FolderRead"})
        );
        assert_eq!(
            body(&["--general-access"]),
            json!({"resourceType": "Folder", "resourceId": 1, "userId": null})
        );
    }
}
