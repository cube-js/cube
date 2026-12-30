use anyhow::Result;
use clap::Subcommand;

use crate::client::Query;
use crate::{output, util, Ctx};

#[derive(clap::Args)]
pub struct Args {
    #[command(subcommand)]
    cmd: Cmd,
}

#[derive(Subcommand)]
enum Cmd {
    /// List API keys
    #[command(alias = "ls")]
    List {
        /// Page size (cursor pagination)
        #[arg(long)]
        first: Option<u64>,
        /// Cursor for the next page (from a previous pageInfo.endCursor)
        #[arg(long)]
        after: Option<String>,
    },
    /// Create an API key (the secret is only returned once)
    Create {
        /// Key name
        #[arg(long)]
        name: Option<String>,
        /// Extra request body fields as JSON (inline, @file, or - for stdin)
        #[arg(long, short = 'd')]
        data: Option<String>,
    },
    /// Show a single API key
    Get {
        /// API key id
        id: String,
    },
    /// Revoke (delete) an API key
    #[command(alias = "rm", alias = "revoke")]
    Delete {
        /// API key id
        id: String,
    },
}

const BASE: &str = "/api/v1/api-keys";

fn list_query(first: Option<u64>, after: &Option<String>) -> Query {
    let mut query = Vec::new();
    util::push(&mut query, "first", &first);
    util::push(&mut query, "after", after);
    query
}

pub async fn command(args: Args, ctx: &Ctx) -> Result<()> {
    let api = ctx.api()?;
    match args.cmd {
        Cmd::List { first, after } => {
            let res = api.get(BASE, &list_query(first, &after)).await?;
            output::print_list(ctx.json, &res, &[("ID", "id"), ("NAME", "name")]);
        }
        Cmd::Create { name, data } => {
            let mut body = util::parse_data(data.as_deref())?;
            util::set(&mut body, "name", &name);
            let res = api.post(BASE, Some(&util::body(body))).await?;
            output::print_json(&res);
        }
        Cmd::Get { id } => {
            let res = api.get(&format!("{BASE}/{id}"), &Vec::new()).await?;
            output::print_json(&res);
        }
        Cmd::Delete { id } => {
            let res = api.delete(&format!("{BASE}/{id}"), None).await?;
            if ctx.json {
                output::print_json(&res);
            } else {
                output::success(&format!("Deleted API key {id}"));
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use clap::Parser;

    #[derive(Parser)]
    struct Cli {
        #[command(flatten)]
        args: Args,
    }

    fn query(argv: &[&str]) -> Query {
        let cli = Cli::try_parse_from([&["cube", "list"], argv].concat()).unwrap();
        match cli.args.cmd {
            Cmd::List { first, after } => list_query(first, &after),
            _ => unreachable!(),
        }
    }

    #[test]
    fn list_sends_the_page_size_and_the_cursor() {
        assert_eq!(
            query(&["--first", "2", "--after", "cursor"]),
            vec![
                ("first".to_string(), "2".to_string()),
                ("after".to_string(), "cursor".to_string()),
            ]
        );
    }

    #[test]
    fn list_without_flags_leaves_the_page_size_to_the_api() {
        assert!(query(&[]).is_empty());
    }
}
