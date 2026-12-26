mod client;
mod commands;
mod config;
mod error;
mod oauth;
mod output;
mod telemetry;
mod update;
mod util;
mod wait;

use anyhow::{bail, Result};
use clap::{Parser, Subcommand};

#[derive(Parser)]
#[command(
    name = "cube",
    display_name = "Cube CLI",
    version = env!("CUBE_CLI_VERSION"),
    about = "Cube Command Line Interface"
)]
struct Cli {
    #[command(flatten)]
    global: GlobalArgs,
    #[command(subcommand)]
    command: Option<Command>,
}

#[derive(clap::Args, Clone)]
pub struct GlobalArgs {
    /// Output raw JSON instead of tables
    #[arg(long, global = true)]
    json: bool,
    /// Cube Cloud API base URL, e.g. https://<tenant>.cubecloud.dev
    #[arg(long, global = true, env = "CUBE_API_URL")]
    api_url: Option<String>,
    /// API token (API key, JWT, or OAuth access token)
    #[arg(long, global = true, env = "CUBE_API_KEY", hide_env_values = true)]
    token: Option<String>,
    /// Named context from the config file to use
    #[arg(long, global = true)]
    context: Option<String>,
}

/// Shared state passed to every command.
pub struct Ctx {
    pub json: bool,
    pub config: config::Config,
    api_url: Option<String>,
    token: Option<String>,
    context: Option<String>,
}

impl Ctx {
    fn new(global: &GlobalArgs) -> Result<Self> {
        Ok(Self {
            json: global.json,
            config: config::Config::load()?,
            api_url: global.api_url.clone(),
            token: global.token.clone(),
            context: global.context.clone(),
        })
    }

    /// The selected context, failing on a `--context` name the config doesn't have.
    fn selected_context(&self) -> Result<Option<(&str, &config::ContextConfig)>> {
        let ctx = self.config.context(self.context.as_deref());
        if let Some(name) = &self.context {
            if ctx.is_none() {
                bail!("context `{name}` not found in config (run `cube login --name {name}`)");
            }
        }
        Ok(ctx)
    }

    /// The API URL and token from flags, env, or the config file, either of which may be
    /// missing. An explicit --token / CUBE_API_KEY wins over the saved one.
    pub fn credentials(&self) -> Result<(Option<String>, Option<String>)> {
        let ctx = self.selected_context()?;
        let url = self
            .api_url
            .clone()
            .or_else(|| ctx.map(|(_, c)| c.url.clone()))
            .map(|u| util::normalize_url(&u));
        let token = self
            .token
            .clone()
            .or_else(|| ctx.map(|(_, c)| c.api_key.clone()));
        Ok((url, token))
    }

    /// Build an authenticated API client from flags, env, or the config file.
    pub fn api(&self) -> Result<client::Client> {
        let ctx = self.selected_context()?;
        // An explicit --token / CUBE_API_KEY disables auto-refresh (it isn't tied to
        // a stored refresh token).
        match self.credentials()? {
            (Some(url), Some(token)) => {
                // Enable auto-refresh only when using the context's own access
                // token and it has a refresh token saved alongside it.
                let refresh = if self.token.is_none() {
                    ctx.and_then(|(name, c)| {
                        c.refresh_token
                            .as_ref()
                            .map(|rt| (rt.clone(), name.to_string()))
                    })
                } else {
                    None
                };
                match refresh {
                    Some((rt, name)) => client::Client::with_refresh(&url, &token, &rt, Some(name)),
                    None => client::Client::new(&url, &token),
                }
            }
            _ => bail!(
                "not logged in: run `cube login`, or set CUBE_API_URL and CUBE_API_KEY \
                 (or pass --api-url/--token)"
            ),
        }
    }
}

#[derive(Subcommand)]
enum Command {
    /// Log in to Cube Cloud and save credentials
    Login(commands::login::Args),
    /// Remove saved credentials
    Logout(commands::logout::Args),
    /// Show the currently authenticated user
    Whoami(commands::whoami::Args),
    /// Manage saved contexts (tenants)
    Context(commands::context::Args),
    /// Show step-by-step instructions for onboarding onto Cube Cloud
    Onboarding(commands::onboarding::Args),

    /// Manage deployments
    #[command(alias = "deployment")]
    Deployments(commands::deployments::Args),
    /// List available deployment regions
    #[command(alias = "region")]
    Regions(commands::regions::Args),
    /// Upload a local project directory to a deployment and build it
    Deploy(commands::deploy::Args),
    /// Compile a deployment's data model and report compilation errors
    Validate(commands::validate::Args),
    /// Print a deployment's recent logs from its production pods or dev-mode worker
    Logs(commands::logs::Args),
    /// GitHub integration: link status, installations, repos, and connect
    #[command(alias = "gh")]
    Github(commands::github::Args),
    /// Manage a deployment's data model files
    #[command(name = "data-model", alias = "dm")]
    DataModel(commands::data_model::Args),
    /// Run a deployment's dbt sync (pull dbt models in as cubes)
    Dbt(commands::dbt::Args),
    /// Convert between a Cube data model and Apache Ossie
    Ossie(commands::ossie::Args),
    /// Publish Cube views as Databricks Metric Views: targets, runs and promotion
    #[command(name = "dbx-mv")]
    DbxMv(commands::dbx_mv::Args),
    /// Run and inspect AI agent evals
    Evals(commands::evals::Args),
    /// Manage deployment environments and environment tokens
    #[command(alias = "environment", alias = "envs")]
    Environments(commands::environments::Args),
    /// Manage deployment environment variables
    #[command(alias = "vars", alias = "variable")]
    Variables(commands::variables::Args),

    /// Manage workspace folders
    #[command(alias = "folder")]
    Folders(commands::folders::Args),
    /// Manage workbooks and dashboards
    #[command(alias = "workbook")]
    Workbooks(commands::workbooks::Args),
    /// Manage reports
    #[command(alias = "report")]
    Reports(commands::reports::Args),
    /// Browse and organize the deployment workspace
    Workspace(commands::workspace::Args),
    /// Browse a deployment's Query History: API requests and the SQL they ran
    #[command(name = "query-history", alias = "qh")]
    QueryHistory(commands::query_history::Args),
    /// Manage scheduled notifications and their recipients
    #[command(alias = "notification")]
    Notifications(commands::notifications::Args),

    /// Manage users
    #[command(alias = "user")]
    Users(commands::users::Args),
    /// Manage user groups
    #[command(alias = "group")]
    Groups(commands::groups::Args),
    /// Manage user attributes and their values
    #[command(alias = "attribute")]
    Attributes(commands::attributes::Args),
    /// Manage custom roles
    #[command(alias = "role")]
    Roles(commands::roles::Args),
    /// Manage resource access policies
    #[command(alias = "policy")]
    Policies(commands::policies::Args),
    /// View and update tenant settings
    Tenant(commands::tenant::Args),

    /// Embed sessions, tokens, dashboards, and embed tenants
    Embed(commands::embed::Args),
    /// Manage OAuth integrations and user OAuth tokens
    #[command(alias = "integration", alias = "oauth")]
    Integrations(commands::integrations::Args),
    /// Manage OIDC token configs
    Oidc(commands::oidc::Args),
    /// Manage API keys for programmatic access
    #[command(name = "api-keys", alias = "api-key")]
    ApiKeys(commands::api_keys::Args),

    /// List agents and agent skills
    #[command(alias = "agent")]
    Agents(commands::agents::Args),
    /// App-level config and theme
    App(commands::app::Args),
    /// Fetch data-model metadata
    Meta(commands::meta::Args),
    /// SCIM v2 user and group provisioning
    Scim(commands::scim::Args),

    /// Show this API's OpenAPI specification (endpoints, parameters, schemas)
    Spec(commands::spec::Args),
    /// Make an authenticated raw API request (escape hatch)
    Api(commands::api::Args),
    /// Update the CLI to the latest release
    Update(commands::update::Args),
    /// Generate shell completions
    Completion(commands::completion::Args),
}

/// Expose the clap command tree for `cube completion`.
pub fn cli_command() -> clap::Command {
    use clap::CommandFactory;
    Cli::command()
}

impl Command {
    /// Canonical command-group name, used for telemetry.
    fn name(&self) -> &'static str {
        use Command::*;
        match self {
            Login(_) => "login",
            Logout(_) => "logout",
            Whoami(_) => "whoami",
            Context(_) => "context",
            Onboarding(_) => "onboarding",
            Deployments(_) => "deployments",
            Regions(_) => "regions",
            Deploy(_) => "deploy",
            Validate(_) => "validate",
            Logs(_) => "logs",
            Github(_) => "github",
            DataModel(_) => "data-model",
            Dbt(_) => "dbt",
            Ossie(_) => "ossie",
            DbxMv(_) => "dbx-mv",
            Evals(_) => "evals",
            Environments(_) => "environments",
            Variables(_) => "variables",
            Folders(_) => "folders",
            Workbooks(_) => "workbooks",
            Reports(_) => "reports",
            Workspace(_) => "workspace",
            QueryHistory(_) => "query-history",
            Notifications(_) => "notifications",
            Users(_) => "users",
            Groups(_) => "groups",
            Attributes(_) => "attributes",
            Roles(_) => "roles",
            Policies(_) => "policies",
            Tenant(_) => "tenant",
            Embed(_) => "embed",
            Integrations(_) => "integrations",
            Oidc(_) => "oidc",
            ApiKeys(_) => "api-keys",
            Agents(_) => "agents",
            App(_) => "app",
            Meta(_) => "meta",
            Scim(_) => "scim",
            Spec(_) => "spec",
            Api(_) => "api",
            Update(_) => "update",
            Completion(_) => "completion",
        }
    }
}

#[tokio::main]
async fn main() {
    // Rust ignores SIGPIPE by default, turning `cube ... | head` into a
    // broken-pipe panic. Restore the default disposition so the process
    // exits quietly when the reader goes away, like other CLI tools.
    #[cfg(unix)]
    unsafe {
        libc::signal(libc::SIGPIPE, libc::SIG_DFL);
    }
    let Cli { global, command } = Cli::parse();
    commands::update::cleanup_stale_binary();

    // Bare `cube` with no subcommand: show the version, then the help text.
    let Some(command) = command else {
        println!("Cube CLI {}", env!("CUBE_CLI_VERSION"));
        println!();
        let _ = cli_command().print_help();
        return;
    };

    // Check for a newer release concurrently with the command; the notice
    // (if any) prints after the command output. Skipped for `update` itself
    // and `completion` (whose output is eval'd by shells). Completion also
    // skips telemetry — it runs on shell startup.
    let is_completion = matches!(command, Command::Completion(_));
    let check = match &command {
        Command::Update(_) | Command::Completion(_) => None,
        _ => Some(update::spawn_check()),
    };
    let command_name = command.name();

    let result = run(global, command).await;
    // API failures are commonly caused by a CLI that lags the API, so they
    // get an extra "try updating" hint below the error.
    let api_error = result.as_ref().err().is_some_and(error::is_api_error);

    if !is_completion {
        let mut props = serde_json::Map::new();
        props.insert("command".into(), serde_json::json!(command_name));
        props.insert("success".into(), serde_json::json!(result.is_ok()));
        telemetry::event("Cube CLI Command", props);
        if let Err(err) = &result {
            let mut props = serde_json::Map::new();
            props.insert("command".into(), serde_json::json!(command_name));
            props.insert("error".into(), serde_json::json!(format!("{err:#}")));
            telemetry::event("Error", props);
        }
        telemetry::flush().await;
    }
    // Print the failure before consulting the release check: only the hint
    // needs that answer, and a slow or unreachable GitHub must not sit between
    // the user and the error they are waiting for.
    if let Err(err) = &result {
        eprintln!("error: {err:#}");
    }
    let outcome = update::resolve(check, api_error).await;
    let announced = update::print_notice(&outcome);
    if result.is_err() {
        if api_error {
            if let Some(hint) = update::api_error_hint(&outcome, announced) {
                eprintln!("{hint}");
            }
        }
        std::process::exit(1);
    }
}

async fn run(global: GlobalArgs, command: Command) -> Result<()> {
    let mut ctx = Ctx::new(&global)?;
    use Command::*;
    match command {
        Login(args) => commands::login::command(args, &mut ctx).await,
        Logout(args) => commands::logout::command(args, &mut ctx).await,
        Whoami(args) => commands::whoami::command(args, &ctx).await,
        Context(args) => commands::context::command(args, &mut ctx).await,
        Onboarding(args) => commands::onboarding::command(args, &ctx).await,
        Deployments(args) => commands::deployments::command(args, &ctx).await,
        Regions(args) => commands::regions::command(args, &ctx).await,
        Deploy(args) => commands::deploy::command(args, &ctx).await,
        Validate(args) => commands::validate::command(args, &ctx).await,
        Logs(args) => commands::logs::command(args, &ctx).await,
        Github(args) => commands::github::command(args, &ctx).await,
        DataModel(args) => commands::data_model::command(args, &ctx).await,
        Dbt(args) => commands::dbt::command(args, &ctx).await,
        Ossie(args) => commands::ossie::command(args, &ctx).await,
        DbxMv(args) => commands::dbx_mv::command(args, &ctx).await,
        Evals(args) => commands::evals::command(args, &ctx).await,
        Environments(args) => commands::environments::command(args, &ctx).await,
        Variables(args) => commands::variables::command(args, &ctx).await,
        Folders(args) => commands::folders::command(args, &ctx).await,
        Workbooks(args) => commands::workbooks::command(args, &ctx).await,
        Reports(args) => commands::reports::command(args, &ctx).await,
        Workspace(args) => commands::workspace::command(args, &ctx).await,
        QueryHistory(args) => commands::query_history::command(args, &ctx).await,
        Notifications(args) => commands::notifications::command(args, &ctx).await,
        Users(args) => commands::users::command(args, &ctx).await,
        Groups(args) => commands::groups::command(args, &ctx).await,
        Attributes(args) => commands::attributes::command(args, &ctx).await,
        Roles(args) => commands::roles::command(args, &ctx).await,
        Policies(args) => commands::policies::command(args, &ctx).await,
        Tenant(args) => commands::tenant::command(args, &ctx).await,
        Embed(args) => commands::embed::command(args, &ctx).await,
        Integrations(args) => commands::integrations::command(args, &ctx).await,
        Oidc(args) => commands::oidc::command(args, &ctx).await,
        ApiKeys(args) => commands::api_keys::command(args, &ctx).await,
        Agents(args) => commands::agents::command(args, &ctx).await,
        App(args) => commands::app::command(args, &ctx).await,
        Meta(args) => commands::meta::command(args, &ctx).await,
        Scim(args) => commands::scim::command(args, &ctx).await,
        Spec(args) => commands::spec::command(args, &ctx).await,
        Api(args) => commands::api::command(args, &ctx).await,
        Update(args) => commands::update::command(args, &ctx).await,
        Completion(args) => commands::completion::command(args),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn unknown_context_suggests_login_with_name() {
        let ctx = Ctx {
            json: false,
            config: config::Config::default(),
            api_url: None,
            token: None,
            context: Some("nope".to_string()),
        };
        let err = ctx.selected_context().unwrap_err().to_string();
        assert!(err.contains("`cube login --name nope`"), "{err}");
    }
}
