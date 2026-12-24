use anyhow::Result;
use clap::Subcommand;
use serde_json::{json, Value};

use crate::client::Query;
use crate::{output, util, Ctx};

#[derive(clap::Args)]
pub struct Args {
    #[command(subcommand)]
    cmd: Cmd,
}

#[derive(clap::Args)]
struct ListFlags {
    /// List the contents of this folder (omit for the root)
    #[arg(long)]
    folder: Option<i64>,
    /// Restrict to item types (repeatable): FOLDER, WORKBOOK, REPORT
    #[arg(long = "type")]
    types: Vec<String>,
    /// Case-insensitive substring match on item names
    #[arg(long)]
    search: Option<String>,
    /// Sort field: updated_at, created_at, name, viewer_last_viewed_at
    #[arg(long)]
    order_by: Option<String>,
    /// ASC or DESC
    #[arg(long)]
    direction: Option<String>,
    /// Page size (cursor pagination)
    #[arg(long)]
    first: Option<u64>,
    /// Cursor for the next page (from a previous pageInfo.endCursor)
    #[arg(long)]
    after: Option<String>,
}

#[derive(Subcommand)]
enum Cmd {
    /// List workspace items (folders, workbooks, reports)
    #[command(alias = "ls")]
    List {
        /// Deployment id
        deployment: i64,
        #[command(flatten)]
        flags: ListFlags,
    },
    /// List items shared with embed users
    Shared {
        /// Deployment id
        deployment: i64,
        #[command(flatten)]
        flags: ListFlags,
    },
    /// Move a workbook, report, or folder into a folder
    Move {
        /// Deployment id
        deployment: i64,
        /// Item type: WORKBOOK, REPORT, or FOLDER
        #[arg(long = "type")]
        item_type: String,
        /// Id of the item to move
        #[arg(long)]
        id: i64,
        /// Destination folder id (omit to move to the workspace root)
        #[arg(long)]
        folder: Option<i64>,
    },
}

fn list_query(flags: &ListFlags) -> Query {
    let mut query = Vec::new();
    util::push(&mut query, "folderId", &flags.folder);
    for t in &flags.types {
        query.push(("types".to_string(), t.clone()));
    }
    util::push(&mut query, "search", &flags.search);
    util::push(&mut query, "orderByField", &flags.order_by);
    util::push(&mut query, "orderByDirection", &flags.direction);
    util::push(&mut query, "first", &flags.first);
    util::push(&mut query, "after", &flags.after);
    query
}

const HEADERS: &[&str] = &["ID", "TYPE", "NAME", "FOLDER", "UPDATED"];

/// Table rows for a workspace listing. A folder names its containing folder
/// `parentId`, where workbooks and reports name it `folderId`, so FOLDER falls
/// back to `parentId`.
fn rows(res: &Value) -> Vec<Vec<String>> {
    output::items(res)
        .iter()
        .map(|item| {
            let cell = |field: &str| output::field(item, field);
            let mut folder = cell("folderId");
            if folder.is_empty() {
                folder = cell("parentId");
            }
            vec![
                cell("id"),
                cell("type"),
                cell("name"),
                folder,
                cell("updatedAt"),
            ]
        })
        .collect()
}

fn print_items(json: bool, res: &Value) {
    if json {
        output::print_json(res);
    } else {
        output::table(HEADERS, rows(res));
    }
}

pub async fn command(args: Args, ctx: &Ctx) -> Result<()> {
    let api = ctx.api()?;
    match args.cmd {
        Cmd::List { deployment, flags } => {
            let res = api
                .get(
                    &format!("/api/v1/deployments/{deployment}/workspace"),
                    &list_query(&flags),
                )
                .await?;
            print_items(ctx.json, &res);
        }
        Cmd::Shared { deployment, flags } => {
            let res = api
                .get(
                    &format!("/api/v1/deployments/{deployment}/shared-workspace"),
                    &list_query(&flags),
                )
                .await?;
            print_items(ctx.json, &res);
        }
        Cmd::Move {
            deployment,
            item_type,
            id,
            folder,
        } => {
            let body = json!({
                "type": item_type,
                "id": id,
                "folderId": folder,
            });
            let res = api
                .post(
                    &format!("/api/v1/deployments/{deployment}/workspace/move"),
                    Some(&body),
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

    #[test]
    fn folder_column_shows_the_parent_of_a_folder() {
        let res = json!({"items": [
            {"id": 7, "type": "FOLDER", "name": "Sales", "parentId": 3, "updatedAt": "t"},
            {"id": 8, "type": "WORKBOOK", "name": "Revenue", "folderId": 7, "updatedAt": "t"},
            {"id": 9, "type": "FOLDER", "name": "Root", "parentId": null, "updatedAt": "t"},
        ]});
        let folders: Vec<String> = rows(&res).into_iter().map(|row| row[3].clone()).collect();
        assert_eq!(folders, ["3", "7", ""]);
    }
}
