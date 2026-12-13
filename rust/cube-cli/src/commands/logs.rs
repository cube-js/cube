use anyhow::Result;
use owo_colors::OwoColorize;

use crate::{output, util, Ctx};

/// Print a deployment's recent logs: production pods and the dev-mode
/// worker, merged in time order unless --source picks one.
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
    /// Log source: production (pods) or dev (dev-mode worker). Defaults to
    /// both, merged in time order; --pod/--container apply to production only
    #[arg(long, value_parser = ["production", "dev"])]
    source: Option<String>,
}

pub async fn command(args: Args, ctx: &Ctx) -> Result<()> {
    let api = ctx.api()?;
    let mut query = Vec::new();
    util::push(&mut query, "pod", &args.pod);
    util::push(&mut query, "container", &args.container);
    util::push(&mut query, "source", &args.source);
    let res = api
        .get(
            &format!("/api/v1/deployments/{}/logs", args.deployment),
            &query,
        )
        .await?;
    if ctx.json {
        output::print_json(&res);
        return Ok(());
    }
    let items = output::items(&res);
    if items.is_empty() {
        eprintln!("{}", "No log lines".dimmed());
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
