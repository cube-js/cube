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
    /// List user attribute definitions
    #[command(alias = "ls")]
    List {
        /// Deprecated: pagination offset (use --after)
        #[arg(long)]
        offset: Option<u64>,
        /// Deprecated: maximum number of items to return (use --first)
        #[arg(long)]
        limit: Option<u64>,
        /// Page size for cursor-based pagination
        #[arg(long)]
        first: Option<u64>,
        /// Cursor for the next page (from a previous pageInfo.endCursor)
        #[arg(long)]
        after: Option<String>,
        /// Name
        #[arg(long)]
        name: Option<String>,
        /// string, number, boolean, string_array, number_array
        #[arg(long = "type")]
        attr_type: Option<String>,
    },
    /// Create a user attribute definition
    Create {
        /// Name
        #[arg(long)]
        name: String,
        /// string, number, boolean, string_array, number_array
        #[arg(long = "type")]
        attr_type: String,
        /// Display name
        #[arg(long)]
        display_name: Option<String>,
        /// Description
        #[arg(long)]
        description: Option<String>,
        /// Default value
        #[arg(long)]
        default_value: Option<String>,
    },
    /// Update a user attribute definition
    Update {
        /// User attribute id
        attribute: i64,
        /// Display name
        #[arg(long)]
        display_name: Option<String>,
        /// Description
        #[arg(long)]
        description: Option<String>,
        /// Default value
        #[arg(long)]
        default_value: Option<String>,
    },
    /// Delete a user attribute definition
    #[command(alias = "rm")]
    Delete {
        /// User attribute id
        attribute: i64,
    },
    /// Get or set attribute values for users
    Values {
        #[command(subcommand)]
        cmd: ValuesCmd,
    },
}

#[derive(Subcommand)]
enum ValuesCmd {
    /// List attribute values for a user
    Get {
        /// User id
        user: i64,
    },
    /// Set a user's value for an attribute
    Set {
        /// User id
        #[arg(long)]
        user: i64,
        /// User attribute id
        #[arg(long)]
        attribute: i64,
        /// Value: true or false for a boolean attribute; comma-separated items for an
        /// array, with `\,` for a literal comma. Write a value that starts with `-` and
        /// isn't a single number as `--value=-a,-b`
        #[arg(long, allow_negative_numbers = true, value_parser = util::nonempty_attribute_value)]
        value: String,
    },
}

pub async fn command(args: Args, ctx: &Ctx) -> Result<()> {
    let api = ctx.api()?;
    match args.cmd {
        Cmd::List {
            offset,
            limit,
            first,
            after,
            name,
            attr_type,
        } => {
            let page_field = util::paging_field(
                util::OFFSET_LIMIT_IN_QUERY,
                offset,
                limit,
                first,
                after.as_deref(),
            )?;
            let mut query = Vec::new();
            util::push(&mut query, "offset", &offset);
            util::push(&mut query, "limit", &limit);
            util::push(&mut query, "first", &first);
            util::push(&mut query, "after", &after);
            util::push(&mut query, "name", &name);
            util::push(&mut query, "type", &attr_type);
            let res = api.get("/api/v1/user-attributes/", &query).await?;
            // Attributes page in the database: `items` already holds exactly the
            // requested page and keeps doing so once the deprecated `data` is
            // removed, so render `items`. Asking for `data` here would turn a
            // future no-op into a failure on a command the server still honors.
            // The flags are still validated: the two paging styles can't mix.
            output::print_list_from(
                ctx.json,
                &res,
                page_field,
                &[
                    ("ID", "id"),
                    ("NAME", "name"),
                    ("TYPE", "type"),
                    ("DISPLAY NAME", "displayName"),
                    ("DEFAULT", "defaultValue"),
                ],
            )?;
        }
        Cmd::Create {
            name,
            attr_type,
            display_name,
            description,
            default_value,
        } => {
            let mut body = serde_json::Map::new();
            body.insert("name".to_string(), json!(name));
            body.insert("type".to_string(), json!(attr_type));
            util::set(&mut body, "displayName", &display_name);
            util::set(&mut body, "description", &description);
            util::set(&mut body, "defaultValue", &default_value);
            let res = api
                .post("/api/v1/user-attributes/", Some(&util::body(body)))
                .await?;
            output::print_json(&res);
        }
        Cmd::Update {
            attribute,
            display_name,
            description,
            default_value,
        } => {
            let mut body = serde_json::Map::new();
            util::set(&mut body, "displayName", &display_name);
            util::set(&mut body, "description", &description);
            util::set(&mut body, "defaultValue", &default_value);
            let res = api
                .put(
                    &format!("/api/v1/user-attributes/{attribute}"),
                    Some(&util::body(body)),
                )
                .await?;
            output::print_json(&res);
        }
        Cmd::Delete { attribute } => {
            api.delete(&format!("/api/v1/user-attributes/{attribute}"), None)
                .await?;
            output::success(&format!("Deleted user attribute {attribute}"));
        }
        Cmd::Values { cmd } => match cmd {
            ValuesCmd::Get { user } => {
                let res = api
                    .get(
                        &format!("/api/v1/user-attribute-values/{user}"),
                        &Vec::new(),
                    )
                    .await?;
                output::print_json(&res);
            }
            ValuesCmd::Set {
                user,
                attribute,
                value,
            } => {
                let res = api
                    .post(
                        "/api/v1/user-attribute-values/",
                        Some(&set_value_body(user, attribute, &value)),
                    )
                    .await?;
                output::print_json(&res);
            }
        },
    }
    Ok(())
}

/// The value goes as a string, as the console sends it: the server turns it into a
/// boolean for a boolean attribute and reads comma-separated items as an array.
fn set_value_body(user: i64, attribute: i64, value: &str) -> serde_json::Value {
    json!({ "userId": user, "userAttributeId": attribute, "value": value })
}

#[cfg(test)]
mod tests {
    use super::*;
    use clap::Parser;

    fn parse_set(args: &[&str]) -> Result<crate::Cli, clap::Error> {
        crate::Cli::try_parse_from(["cube", "attributes", "values", "set"].iter().chain(args))
    }

    #[test]
    fn set_sends_integer_ids_and_the_value() {
        assert_eq!(
            set_value_body(42, 7, "APAC"),
            json!({ "userId": 42, "userAttributeId": 7, "value": "APAC" })
        );
    }

    #[test]
    fn set_refuses_a_non_integer_id_before_any_request() {
        let ids = |user, attribute| {
            parse_set(&["--user", user, "--attribute", attribute, "--value", "x"])
        };
        assert!(ids("42", "7").is_ok());
        assert!(ids("alice", "7").is_err());
        assert!(ids("42", "region").is_err());
    }

    #[test]
    fn set_requires_a_non_empty_value() {
        let value =
            |args: &[&str]| parse_set(&[&["--user", "42", "--attribute", "7"], args].concat());
        assert!(value(&[]).is_err());
        assert!(value(&["--value", ""]).is_err());
        assert!(value(&["--value", " "]).is_err());
        assert!(value(&["--value", "-5"]).is_ok());
        assert!(value(&["--value=-5,-6"]).is_ok());
        // A forgotten value must not swallow the next flag as the value.
        assert!(value(&["--value", "--json"]).is_err());
    }
}
