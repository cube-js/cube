use anyhow::{bail, Result};
use clap::{Subcommand, ValueEnum};
use serde_json::{json, Map, Value};

use crate::{output, util, Ctx};

/// The license tier a role confers, as the console's Base Role field.
#[derive(Clone, Copy, ValueEnum)]
enum Tier {
    View,
    Explore,
    Develop,
}

impl Tier {
    fn action(self) -> &'static str {
        match self {
            Tier::View => "AIBIView",
            Tier::Explore => "AIBIExplore",
            Tier::Develop => "AIBIDevelop",
        }
    }
}

#[derive(clap::Args)]
pub struct Args {
    #[command(subcommand)]
    cmd: Cmd,
}

#[derive(Subcommand)]
enum Cmd {
    /// List custom roles
    #[command(alias = "ls")]
    List {
        /// Page size (cursor pagination)
        #[arg(long)]
        first: Option<u64>,
        /// Cursor for the next page (from a previous pageInfo.endCursor)
        #[arg(long)]
        after: Option<String>,
    },
    /// Create a custom role, optionally scoped to deployments
    Create {
        /// Role name (a built-in name such as Admin is rejected)
        #[arg(long)]
        name: String,
        /// Role description
        #[arg(long)]
        description: Option<String>,
        /// License tier the role confers (the console's Base Role). Without one its
        /// holders have no tier and cannot use the product. Also grants SignIn, unless
        /// you pass --no-sign-in
        #[arg(long, value_enum)]
        tier: Option<Tier>,
        /// Leave SignIn out of what --tier grants, for a role whose holders should reach
        /// Cube only through the API
        #[arg(long, requires = "tier")]
        no_sign_in: bool,
        /// Deployment id to scope the role to, or All; repeat for several
        #[arg(long = "deployment")]
        deployments: Vec<String>,
        /// Action to grant on those deployments, e.g. DeploymentRead; repeat for several
        #[arg(long = "action")]
        actions: Vec<String>,
        /// Extra request body fields as JSON (inline, @file, or - for stdin). The flags
        /// above win over the same key here; a policy they build is appended to these
        #[arg(long, short = 'd')]
        data: Option<String>,
    },
    /// Show a single custom role
    Get {
        /// Role id
        #[arg(allow_negative_numbers = true)]
        role: i64,
    },
    /// Update a custom role
    Update {
        /// Role id
        #[arg(allow_negative_numbers = true)]
        role: i64,
        /// New role name
        #[arg(long)]
        name: Option<String>,
        /// New description
        #[arg(long)]
        description: Option<String>,
        /// License tier to set (the console's Base Role). REPLACES every policy the role
        /// has, as --deployment does. Also grants SignIn, even if the role didn't have
        /// it, unless you pass --no-sign-in
        #[arg(long, value_enum)]
        tier: Option<Tier>,
        /// Leave SignIn out of what --tier grants. Pass it each time you set the tier of
        /// a role whose holders should reach Cube only through the API
        #[arg(long, requires = "tier")]
        no_sign_in: bool,
        /// Deployment to scope the role to, or All; repeat for several. REPLACES every
        /// policy the role already has, tier included — read the role first and pass the
        /// full set with --data to keep them
        #[arg(long = "deployment")]
        deployments: Vec<String>,
        /// Action to grant on those deployments, e.g. DeploymentRead; repeat for several
        #[arg(long = "action")]
        actions: Vec<String>,
        /// Extra request body fields as JSON (inline, @file, or - for stdin). The flags
        /// above win over the same key here; a policy they build is appended to these
        #[arg(long, short = 'd')]
        data: Option<String>,
    },
    /// Delete a custom role
    #[command(alias = "rm")]
    Delete {
        /// Role id
        #[arg(allow_negative_numbers = true)]
        role: i64,
    },
    /// Grant a role to a user
    Assign {
        /// Role id (a built-in role's id is negative)
        #[arg(allow_negative_numbers = true)]
        role: i64,
        /// User id
        user: i64,
    },
    /// Revoke a role from a user
    Unassign {
        /// Role id (a built-in role's id is negative)
        #[arg(allow_negative_numbers = true)]
        role: i64,
        /// User id
        user: i64,
    },
}

const BASE: &str = "/api/v1/roles";

/// The `--deployment`/`--action` pair as one `Deployment` policy.
///
/// The server rejects a policy that grants no action or names no resource, so
/// the two flags only make sense together and are refused apart rather than
/// guessed at: defaulting either one would invent a grant the caller did not
/// ask for.
fn deployment_policy(deployments: &[String], actions: &[String]) -> Result<Option<Value>> {
    match (deployments.is_empty(), actions.is_empty()) {
        (true, true) => Ok(None),
        (true, false) => bail!("--action needs --deployment to say what it is granted on"),
        (false, true) => {
            bail!("--deployment needs --action to say what the role grants, e.g. --action DeploymentRead")
        }
        (false, false) => Ok(Some(json!({
            "resourceType": "Deployment",
            "actions": actions,
            "resources": deployments,
        }))),
    }
}

/// Whether a policy from `--data` lets the role's holders sign in to the console.
fn grants_sign_in(policy: &Value) -> bool {
    policy["resourceType"] == "Global"
        && policy["actions"]
            .as_array()
            .is_some_and(|actions| actions.iter().any(|a| a == "SignIn" || a == "All"))
}

/// The policies to send, or `None` to leave the field out.
///
/// `--tier` becomes the `Global` policy the console calls the Base Role, and
/// the deployment flags the `Deployment` one; both are appended to whatever
/// `--data` carried, so the two compose instead of overwriting each other.
/// The tier's policy also grants `SignIn`, which the console ticks on a new
/// role, unless `--data` already does or `no_sign_in` withholds it.
/// `required_empty` is for create, where the server requires `policies`: with
/// nothing to send it becomes `[]`, a role that grants nothing yet. Update
/// omits it instead, because there a `[]` would strip the role's existing
/// grants.
fn policies_for(
    data: &Map<String, Value>,
    tier: Option<Tier>,
    no_sign_in: bool,
    deployments: &[String],
    actions: &[String],
    required_empty: bool,
) -> Result<Option<Value>> {
    let mut policies = match data.get("policies") {
        Some(Value::Array(existing)) => existing.clone(),
        Some(_) => bail!("policies in --data must be an array"),
        None => Vec::new(),
    };
    let data_signs_in = policies.iter().any(grants_sign_in);
    if no_sign_in && data_signs_in {
        bail!("--no-sign-in contradicts --data, whose Global policy grants SignIn or All: drop one of them");
    }
    let tier_policy = tier.map(|tier| {
        let mut actions = vec![tier.action()];
        if !no_sign_in && !data_signs_in {
            actions.push("SignIn");
        }
        json!({
            "resourceType": "Global",
            "actions": actions,
            "resources": ["All"],
        })
    });
    let from_flags = deployment_policy(deployments, actions)?;
    let had_data = data.contains_key("policies");
    if let Some(policy) = tier_policy {
        policies.push(policy);
    }
    if let Some(policy) = from_flags {
        policies.push(policy);
    } else if policies.is_empty() && !had_data {
        return Ok(required_empty.then(|| json!([])));
    }
    Ok(Some(Value::Array(policies)))
}

pub async fn command(args: Args, ctx: &Ctx) -> Result<()> {
    let api = ctx.api()?;
    match args.cmd {
        Cmd::List { first, after } => {
            let mut query = Vec::new();
            util::push(&mut query, "first", &first);
            util::push(&mut query, "after", &after);
            let res = api.get(&format!("{BASE}/"), &query).await?;
            output::print_list(
                ctx.json,
                &res,
                &[
                    ("ID", "id"),
                    ("NAME", "name"),
                    ("DESCRIPTION", "description"),
                ],
            );
        }
        Cmd::Create {
            name,
            description,
            tier,
            no_sign_in,
            deployments,
            actions,
            data,
        } => {
            let mut body = util::parse_data(data.as_deref())?;
            let policies = policies_for(&body, tier, no_sign_in, &deployments, &actions, true)?;
            body.insert("name".to_string(), json!(name));
            util::set(&mut body, "description", &description);
            if let Some(policies) = policies {
                body.insert("policies".to_string(), policies);
            }
            let res = api
                .post(&format!("{BASE}/"), Some(&util::body(body)))
                .await?;
            output::print_json(&res);
        }
        Cmd::Get { role } => {
            let res = api.get(&format!("{BASE}/{role}"), &Vec::new()).await?;
            output::print_json(&res);
        }
        Cmd::Update {
            role,
            name,
            description,
            tier,
            no_sign_in,
            deployments,
            actions,
            data,
        } => {
            let mut body = util::parse_data(data.as_deref())?;
            let policies = policies_for(&body, tier, no_sign_in, &deployments, &actions, false)?;
            util::set(&mut body, "name", &name);
            util::set(&mut body, "description", &description);
            if let Some(policies) = policies {
                body.insert("policies".to_string(), policies);
            }
            let res = api
                .put(&format!("{BASE}/{role}"), Some(&util::body(body)))
                .await?;
            output::print_json(&res);
        }
        Cmd::Delete { role } => {
            let res = api.delete(&format!("{BASE}/{role}"), None).await?;
            if ctx.json {
                output::print_json(&res);
            } else {
                output::success(&format!("Deleted role {role}"));
            }
        }
        Cmd::Assign { role, user } => {
            let res = api
                .put(&format!("{BASE}/{role}/users/{user}"), None)
                .await?;
            if ctx.json {
                output::print_json(&res);
            } else {
                output::success(&format!("Granted role {role} to user {user}"));
            }
        }
        Cmd::Unassign { role, user } => {
            let res = api
                .delete(&format!("{BASE}/{role}/users/{user}"), None)
                .await?;
            if ctx.json {
                output::print_json(&res);
            } else {
                output::success(&format!("Revoked role {role} from user {user}"));
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn data(raw: &str) -> Map<String, Value> {
        util::parse_data(Some(raw)).unwrap()
    }

    #[test]
    fn scoping_a_role_to_deployments_builds_one_deployment_policy() {
        let policies = policies_for(
            &Map::new(),
            None,
            false,
            &["42".to_string(), "43".to_string()],
            &["DeploymentRead".to_string()],
            true,
        )
        .unwrap()
        .unwrap();

        assert_eq!(
            policies,
            json!([{
                "resourceType": "Deployment",
                "actions": ["DeploymentRead"],
                "resources": ["42", "43"],
            }])
        );
    }

    #[test]
    fn deployment_ids_stay_strings_so_all_is_expressible() {
        // `resources` is a string array server-side, and "All" shares it with the
        // numeric ids, so neither can be parsed as a number on the way in.
        let policies = policies_for(
            &Map::new(),
            None,
            false,
            &["All".to_string()],
            &["DeploymentRead".to_string()],
            true,
        )
        .unwrap()
        .unwrap();

        assert_eq!(policies[0]["resources"], json!(["All"]));
    }

    #[test]
    fn one_flag_without_the_other_is_refused_rather_than_guessed() {
        let deployments = ["42".to_string()];
        let actions = ["DeploymentRead".to_string()];

        assert!(policies_for(&Map::new(), None, false, &deployments, &[], true).is_err());
        assert!(policies_for(&Map::new(), None, false, &[], &actions, true).is_err());
    }

    #[test]
    fn create_sends_an_empty_list_where_update_leaves_policies_alone() {
        // The server requires `policies` on create, but on update a `[]` would
        // strip the role's grants — so the same absence has to mean each.
        assert_eq!(
            policies_for(&Map::new(), None, false, &[], &[], true).unwrap(),
            Some(json!([]))
        );
        assert_eq!(
            policies_for(&Map::new(), None, false, &[], &[], false).unwrap(),
            None
        );
    }

    #[test]
    fn a_flag_policy_is_appended_to_the_ones_data_carried() {
        let body = data(
            r#"{"policies": [{"resourceType": "Global", "actions": ["BillingRead"], "resources": ["All"]}]}"#,
        );
        let policies = policies_for(
            &body,
            None,
            false,
            &["42".to_string()],
            &["DeploymentRead".to_string()],
            true,
        )
        .unwrap()
        .unwrap();

        let policies = policies.as_array().unwrap();
        assert_eq!(policies.len(), 2);
        assert_eq!(policies[0]["resourceType"], "Global");
        assert_eq!(policies[1]["resourceType"], "Deployment");
    }

    #[test]
    fn data_policies_survive_on_update_without_the_flags() {
        let body = data(r#"{"policies": []}"#);

        // An explicit `[]` in --data is a request to clear them, so it has to reach
        // the server rather than be read as "nothing to send".
        assert_eq!(
            policies_for(&body, None, false, &[], &[], false).unwrap(),
            Some(json!([]))
        );
    }

    #[test]
    fn a_tier_becomes_the_global_policy_the_console_calls_a_base_role() {
        let policies = policies_for(&Map::new(), Some(Tier::Develop), false, &[], &[], true)
            .unwrap()
            .unwrap();

        assert_eq!(
            policies,
            json!([{
                "resourceType": "Global",
                "actions": ["AIBIDevelop", "SignIn"],
                "resources": ["All"],
            }])
        );
    }

    #[test]
    fn a_tier_and_a_deployment_scope_are_sent_as_two_policies() {
        // The pair the ticket's pipeline needs: a role that both licenses its
        // holder and scopes them, without reaching for --data.
        let policies = policies_for(
            &Map::new(),
            Some(Tier::Explore),
            false,
            &["42".to_string()],
            &["DeploymentRead".to_string()],
            true,
        )
        .unwrap()
        .unwrap();

        let policies = policies.as_array().unwrap();
        assert_eq!(policies.len(), 2);
        assert_eq!(policies[0]["actions"], json!(["AIBIExplore", "SignIn"]));
        assert_eq!(policies[1]["resourceType"], "Deployment");
    }

    #[test]
    fn a_tier_alone_is_enough_to_send_policies_on_update() {
        // Update omits an absent `policies`, but a tier is something to send, so
        // it must not be swallowed by that rule.
        assert!(
            policies_for(&Map::new(), Some(Tier::View), false, &[], &[], false)
                .unwrap()
                .is_some()
        );
    }

    #[test]
    fn a_non_array_policies_in_data_is_rejected() {
        let body = data(r#"{"policies": "DeploymentRead"}"#);

        assert!(policies_for(&body, None, false, &[], &[], true).is_err());
    }

    /// The policies a tier sends beside the ones `--data` carried.
    fn with_tier(body: &Map<String, Value>, no_sign_in: bool) -> Result<Option<Value>> {
        policies_for(body, Some(Tier::View), no_sign_in, &[], &[], false)
    }

    fn global(actions: Value) -> Value {
        json!({"resourceType": "Global", "actions": actions, "resources": ["All"]})
    }

    #[test]
    fn a_tier_grants_sign_in_on_update_too() {
        // The policies sent replace the role's, so leaving SignIn out would lock
        // out everyone who holds it.
        assert_eq!(
            with_tier(&Map::new(), false).unwrap(),
            Some(json!([global(json!(["AIBIView", "SignIn"]))]))
        );
    }

    #[test]
    fn no_sign_in_leaves_the_tier_alone_in_its_policy() {
        assert_eq!(
            with_tier(&Map::new(), true).unwrap(),
            Some(json!([global(json!(["AIBIView"]))]))
        );
    }

    #[test]
    fn a_tier_does_not_repeat_the_sign_in_data_grants() {
        for granted in ["SignIn", "All"] {
            let policy = global(json!(["BillingRead", granted]));
            let body = data(&json!({ "policies": [policy] }).to_string());

            assert_eq!(
                with_tier(&body, false).unwrap(),
                Some(json!([policy, global(json!(["AIBIView"]))]))
            );
        }
    }

    #[test]
    fn a_tier_adds_sign_in_beside_data_that_does_not_grant_it() {
        for policy in [
            global(json!(["BillingRead"])),
            json!({"resourceType": "Deployment", "actions": ["All"], "resources": ["All"]}),
        ] {
            let body = data(&json!({ "policies": [policy] }).to_string());

            assert_eq!(
                with_tier(&body, false).unwrap(),
                Some(json!([policy, global(json!(["AIBIView", "SignIn"]))]))
            );
        }
    }

    #[test]
    fn no_sign_in_is_refused_when_data_grants_it() {
        for granted in ["SignIn", "All"] {
            let body = data(&json!({ "policies": [global(json!([granted]))] }).to_string());

            let err = with_tier(&body, true).unwrap_err();
            assert!(err.to_string().contains("--no-sign-in"), "{err}");
        }
    }

    #[test]
    fn no_sign_in_needs_a_tier_to_withhold_it_from() {
        use clap::Parser;

        for cmd in [
            vec!["cube", "roles", "create", "--name", "x"],
            vec!["cube", "roles", "update", "1"],
        ] {
            let parse = |args: &[&str]| crate::Cli::try_parse_from([cmd.as_slice(), args].concat());

            let err = parse(&["--no-sign-in"]).err().expect("--tier is required");
            assert!(err.to_string().contains("--tier"), "{err}");
            assert!(parse(&["--no-sign-in", "--tier", "view"]).is_ok());
        }
    }
}
