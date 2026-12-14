use anyhow::Result;
use owo_colors::OwoColorize;

use crate::{client::Query, output, util, Ctx};

/// Print a deployment's recent logs from its production pods, or from its
/// dev-mode worker with --source dev.
#[derive(clap::Args)]
pub struct Args {
    /// Deployment id
    deployment: i64,
    /// Only this production pod (defaults to all tailable pods)
    #[arg(long)]
    pod: Option<String>,
    /// Container within a production pod: cubejs-server (default), vector,
    /// api-proxy, …
    #[arg(long, short = 'c')]
    container: Option<String>,
    /// Log source: production (pods) or dev (dev-mode worker); --pod and
    /// --container apply to production only
    #[arg(long, value_parser = ["production", "dev"], default_value = "production")]
    source: String,
}

/// Always sends `source`: without it, the API merges both sources.
fn query(args: &Args) -> Query {
    let mut query = vec![("source".to_string(), args.source.clone())];
    util::push(&mut query, "pod", &args.pod);
    util::push(&mut query, "container", &args.container);
    query
}

pub async fn command(args: Args, ctx: &Ctx) -> Result<()> {
    let api = ctx.api()?;
    let res = api
        .get(
            &format!("/api/v1/deployments/{}/logs", args.deployment),
            &query(&args),
        )
        .await?;
    if ctx.json {
        output::print_json(&res);
        return Ok(());
    }
    let items = output::items(&res);
    if items.is_empty() {
        eprintln!("{}", "No log lines".dimmed());
        if args.source == "production" && args.pod.is_none() && args.container.is_none() {
            // A deployment with no running pods logs only on the dev-mode worker.
            eprintln!(
                "{}",
                "To read the dev-mode worker's logs, add --source dev".dimmed()
            );
        }
        return Ok(());
    }
    for item in items {
        let date = output::field(&item, "date");
        let pod = output::field(&item, "pod");
        let message = output::field(&item, "message");
        println!(
            "{} {} {}",
            date.dimmed(),
            format!("[{pod}]").cyan(),
            message.trim_end()
        );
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

    fn parse(argv: &[&str]) -> Args {
        Cli::try_parse_from([&["cube", "7"], argv].concat())
            .unwrap()
            .args
    }

    fn source(query: &Query) -> Option<&str> {
        query
            .iter()
            .find(|(key, _)| key == "source")
            .map(|(_, value)| value.as_str())
    }

    #[test]
    fn source_defaults_to_production() {
        assert_eq!(source(&query(&parse(&[]))), Some("production"));
        assert_eq!(source(&query(&parse(&["--source", "dev"]))), Some("dev"));
        assert!(Cli::try_parse_from(["cube", "7", "--source", "all"]).is_err());
    }
}
