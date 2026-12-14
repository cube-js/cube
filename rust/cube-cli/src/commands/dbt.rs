use std::collections::{BTreeSet, HashSet};
use std::path::Path;
use std::time::{Duration, Instant};

use anyhow::{bail, Context as _, Result};
use clap::Subcommand;
use owo_colors::OwoColorize;
use serde_json::Value;

use crate::client::{Client, Query};
use crate::wait::{self, Progress, Wait};
use crate::{output, util, Ctx};

/// Run a deployment's dbt sync: convert a dbt project or uploaded manifest into
/// cubes, and commit them to a fresh branch.
#[derive(clap::Args)]
pub struct Args {
    #[command(subcommand)]
    cmd: Cmd,
}

/// Per-run overrides of the deployment's saved dbt pull options, so several dbt
/// projects can share one deployment: each pulls into its own folder under its own
/// cube-name prefix.
#[derive(clap::Args, Default)]
struct Overrides {
    /// Folder in the data model repository to write the generated cubes into for this
    /// run, e.g. `model/cubes/dbt/sales` (defaults to the deployment's Output path)
    #[arg(long, value_name = "PATH", value_parser = util::nonempty_repo_path)]
    output_path: Option<String>,
    /// Prefix for the generated cube names for this run, e.g. `sales_`; `''` for none
    /// (defaults to the deployment's Name prefix)
    #[arg(long, value_name = "PREFIX")]
    name_prefix: Option<String>,
}

impl Overrides {
    fn apply(&self, body: &mut serde_json::Map<String, Value>) {
        util::set(body, "outputPath", &self.output_path);
        util::set(body, "namePrefix", &self.name_prefix);
    }
}

#[derive(Subcommand)]
enum Cmd {
    /// Start a dbt sync
    Sync {
        /// Deployment id
        deployment: i64,
        /// Git ref in the dbt repository to sync — a branch or tag, not a commit
        /// SHA. Overrides the branch saved on the dbt integration for this sync
        /// only, so CI can test the ref under review.
        #[arg(long, value_parser = util::nonempty_ref)]
        r#ref: Option<String>,
        /// Read and upload a dbt manifest from this path (`-` for stdin), instead
        /// of cloning the dbt repository and running dbt
        #[arg(
            long,
            value_name = "PATH",
            value_parser = util::nonempty_path,
            conflicts_with = "ref"
        )]
        manifest: Option<String>,
        /// Name for the Cube branch the generated cubes land on (defaults to a
        /// generated `dbt-sync/…` name)
        #[arg(long, value_parser = util::nonempty)]
        branch: Option<String>,
        #[command(flatten)]
        overrides: Overrides,
        /// Wait for the sync to finish, then print its result
        #[arg(long)]
        wait: bool,
        /// Give up waiting for the sync after this long; reading its result may take 30s more
        #[arg(long, default_value = "30m", value_parser = util::parse_duration, requires = "wait")]
        timeout: Duration,
        /// How often to poll while waiting
        #[arg(long, default_value = "5s", value_parser = util::parse_duration, requires = "wait")]
        poll: Duration,
    },
    /// Generate cubes from a dbt manifest and write them locally, committing nothing
    ///
    /// The CI half of the dbt integration: your pipeline runs dbt, uploads the
    /// manifest it produced, and gets the cube YAML back to commit through its own
    /// review. Cube needs no access to the dbt repository, creates no branch, and
    /// writes nothing to the Cube data model.
    Generate {
        /// Deployment id
        deployment: i64,
        /// Read and upload a dbt manifest from this path (`-` for stdin)
        #[arg(long, value_name = "PATH", value_parser = util::nonempty_path)]
        manifest: String,
        /// Directory to write into — the ROOT of your data model project, since the
        /// generated paths are project-relative (`model/cubes/dbt/...`, or under
        /// `--output-path`) and are honoured as they come
        #[arg(long, value_name = "DIR", default_value = ".", value_parser = util::nonempty_path)]
        out: String,
        #[command(flatten)]
        overrides: Overrides,
        /// Compare with what is already on disk instead of writing, and exit
        /// non-zero if anything differs — a PR gate for "the committed cubes match
        /// the dbt project"
        #[arg(long)]
        check: bool,
        /// Give up waiting for the run after this long
        #[arg(long, default_value = "30m", value_parser = util::parse_duration)]
        timeout: Duration,
        /// How often to poll while waiting
        #[arg(long, default_value = "5s", value_parser = util::parse_duration)]
        poll: Duration,
    },
    /// Show the status of a dbt sync
    Status {
        /// Deployment id
        deployment: i64,
        /// Sync job id, as returned by `sync`
        sync_job_id: String,
        /// Wait for the sync to finish
        #[arg(long)]
        wait: bool,
        /// Give up waiting after this long (30s, 15m, 1h)
        #[arg(long, default_value = "30m", value_parser = util::parse_duration, requires = "wait")]
        timeout: Duration,
        /// How often to poll while waiting
        #[arg(long, default_value = "5s", value_parser = util::parse_duration, requires = "wait")]
        poll: Duration,
    },
    /// Show what a completed dbt sync generated
    Result {
        /// Deployment id
        deployment: i64,
        /// Sync job id, as returned by `sync`
        sync_job_id: String,
    },
    /// Show a dbt sync's phase timeline, including the text a failed phase produced
    ///
    /// No paging flags: one sync's timeline is one page, bounded by the number of
    /// phases it ran, so flags would be accepted here and ignored by the server.
    Logs {
        /// Deployment id
        deployment: i64,
        /// Sync job id, as returned by `sync`
        sync_job_id: String,
    },
    /// List a deployment's recent dbt syncs
    #[command(aliases = ["list", "ls"])]
    History {
        /// Deployment id
        deployment: i64,
        /// Only runs with this status, case-sensitive: RUNNING, COMPLETED, FAILED,
        /// CANCELLED, UNKNOWN
        #[arg(long, value_parser = util::nonempty_filter)]
        status: Option<String>,
        /// Only runs started this way, case-sensitive: manual, api, webhook, agent,
        /// unknown
        #[arg(long, value_parser = util::nonempty_filter)]
        trigger: Option<String>,
        /// Page size for cursor-based pagination (at most 100 per page)
        #[arg(long)]
        first: Option<u64>,
        /// Cursor for the next page (from a previous pageInfo.endCursor)
        #[arg(long)]
        after: Option<String>,
    },
    /// Cancel a running dbt sync
    Cancel {
        /// Deployment id
        deployment: i64,
        /// Sync job id, as returned by `sync`
        sync_job_id: String,
    },
}

fn base(deployment: i64) -> String {
    format!("/api/v1/deployments/{deployment}/dbt-sync")
}

/// Read locally so the API receives a JSON object rather than a string containing JSON.
/// The server owns dbt artifact and schema-version validation.
fn read_manifest(path: &str) -> Result<Value> {
    let (raw, source) = util::read_text(path, "dbt manifest")?;

    parse_manifest(&raw, &source)
}

fn parse_manifest(raw: &str, source: &str) -> Result<Value> {
    let manifest: Value = serde_json::from_str(raw)
        .with_context(|| format!("dbt manifest from {source} is not valid JSON"))?;
    if !manifest.is_object() {
        bail!("dbt manifest from {source} must be a JSON object");
    }

    Ok(manifest)
}

/// Build the start payload in one place so the source discriminator can never be sent
/// without the manifest it describes (or vice versa). Omitting a manifest deliberately
/// omits `source` too, preserving the server's backwards-compatible git default.
fn start_body(
    branch: &Option<String>,
    r#ref: &Option<String>,
    manifest: Option<Value>,
    overrides: &Overrides,
) -> Value {
    let mut body = serde_json::Map::new();
    util::set(&mut body, "branchName", branch);
    util::set(&mut body, "ref", r#ref);
    overrides.apply(&mut body);
    if let Some(manifest) = manifest {
        body.insert("source".to_string(), Value::String("manifest".to_string()));
        body.insert("manifest".to_string(), manifest);
    }

    util::body(body)
}

/// Build the generate payload. `output: "files"` is what makes the run commit
/// nothing; `source: "manifest"` is required alongside it because a generate run
/// has no repository to read from.
fn generate_body(manifest: Value, overrides: &Overrides) -> Value {
    let mut body = serde_json::Map::new();
    body.insert("source".to_string(), Value::String("manifest".to_string()));
    body.insert("output".to_string(), Value::String("files".to_string()));
    overrides.apply(&mut body);
    body.insert("manifest".to_string(), manifest);

    util::body(body)
}

/// The dbt metrics a manifest defines, by unique ID.
fn defined_metric_ids(manifest: &Value) -> HashSet<String> {
    manifest
        .get("metrics")
        .and_then(Value::as_object)
        .map(|metrics| metrics.keys().cloned().collect())
        .unwrap_or_default()
}

/// Every dbt metric ID (`metric.<package>.<name>`) a cube file names. A token scan
/// rather than a YAML parse, so a hand-edited or invalid file that still names the
/// metric counts, as it does for a pull.
fn imported_metric_ids(content: &str) -> impl Iterator<Item = &str> {
    let is_id_char = |c: char| c.is_ascii_alphanumeric() || c == '_' || c == '.';
    content
        .match_indices("metric.")
        .filter_map(move |(start, _)| {
            if content[..start].ends_with(is_id_char) {
                return None;
            }
            let rest = &content[start..];
            let end = rest.find(|c: char| !is_id_char(c)).unwrap_or(rest.len());
            Some(rest[..end].trim_end_matches('.'))
        })
}

/// Metrics the files on disk import and no generated file does, though the manifest
/// still defines them: writing the generated files would drop their measures.
fn dropped_metric_ids(
    on_disk: &[String],
    generated: &[(String, String)],
    defined: &HashSet<String>,
) -> BTreeSet<String> {
    let kept: HashSet<&str> = generated
        .iter()
        .flat_map(|(_, content)| imported_metric_ids(content))
        .collect();

    on_disk
        .iter()
        .flat_map(|content| imported_metric_ids(content))
        .filter(|id| !kept.contains(id) && defined.contains(*id))
        .map(str::to_string)
        .collect()
}

/// The current contents of the generated paths beneath `root`; a path not written yet
/// has none.
fn read_existing(root: &Path, files: &[(String, String)]) -> Result<Vec<String>> {
    let mut contents = Vec::new();
    for (path, _) in files {
        let target = util::resolve_within(root, path)?;
        match std::fs::read(&target) {
            Ok(bytes) => contents.push(String::from_utf8_lossy(&bytes).into_owned()),
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
            Err(err) => {
                return Err(
                    anyhow::Error::new(err).context(format!("could not read {}", target.display()))
                );
            }
        }
    }

    Ok(contents)
}

/// Stops a run that would drop the measures of metrics it skipped as not importable
/// exactly, the way a pull does. With metric import off nothing is skipped, and the
/// measures go as asked.
fn ensure_imported_metrics_kept(dropped: &BTreeSet<String>, result: &Value) -> Result<()> {
    let stats = result.get("manifestStats").unwrap_or(&Value::Null);
    let unsupported = stats
        .get("unsupportedMetrics")
        .and_then(Value::as_u64)
        .unwrap_or(0);
    if dropped.is_empty() || unsupported == 0 {
        return Ok(());
    }

    let skipped = output::items(stats.get("skippedMetrics").unwrap_or(&Value::Null));
    let skipped_ids: HashSet<&str> = skipped
        .iter()
        .filter_map(|metric| metric.get("uniqueId")?.as_str())
        .collect();
    // The list holds the first 25 only; when it is whole, a metric it lacks was not
    // skipped, so it is not this guard's to keep.
    let complete = skipped_ids.len() as u64 == unsupported;
    let lines: Vec<String> = dropped
        .iter()
        .filter(|id| !complete || skipped_ids.contains(id.as_str()))
        .map(|id| {
            let reason = skipped
                .iter()
                .find(|metric| metric.get("uniqueId").and_then(Value::as_str) == Some(id))
                .and_then(|metric| metric.get("reason")?.as_str());
            match reason {
                Some(reason) => format!("  - {id}: {reason}"),
                None => format!("  - {id}"),
            }
        })
        .collect();
    if lines.is_empty() {
        return Ok(());
    }

    bail!(
        "your cube files import these dbt metrics, and this run could not import them \
         exactly, so writing would drop their measures:\n{}\nMake them importable in dbt, \
         or delete their measures from your cube files to drop them, then run again",
        lines.join("\n")
    )
}

/// Reads the files the generated ones would replace, and stops when that would drop a
/// skipped metric's measure. The run result is read only when a metric would go.
async fn ensure_generate_keeps_metrics(
    api: &Client,
    deployment: i64,
    sync_job_id: &str,
    poll: Duration,
    root: &Path,
    files: &[(String, String)],
    defined: &HashSet<String>,
) -> Result<()> {
    let dropped = dropped_metric_ids(&read_existing(root, files)?, files, defined);
    if dropped.is_empty() {
        return Ok(());
    }
    let result = fetch_result(api, deployment, sync_job_id, poll).await?;

    ensure_imported_metrics_kept(&dropped, &result)
}

/// A server that predates `output` accepts the unknown field and commits to a branch
/// as usual — the silent downgrade `ensure_manifest_source` guards against, worse
/// here because by the time we notice, the branch exists in the customer's
/// repository and the review mail has gone out. A run that commits nothing reports
/// no branch, so a branch name coming back is the tell, and it costs no request.
fn ensure_nothing_was_committed(started: &Value) -> Result<()> {
    let branch = output::field(started, "branchName");
    if util::is_blank(&branch) {
        return Ok(());
    }

    bail!(
        "this deployment's Cube version does not support generating without committing: \
         it created the branch {branch} and committed the generated cubes there. Delete \
         that branch if it is unwanted, and upgrade before relying on `dbt generate`"
    )
}

/// A server that predates `outputPath` drops it and writes to the saved Output path,
/// clobbering another project's cubes; a generated file outside the requested folder is the tell.
/// A requested folder above the saved Output path can't be told apart this way.
fn ensure_output_path_was_applied<'a>(
    output_path: &Option<String>,
    generated: impl IntoIterator<Item = &'a str>,
) -> Result<()> {
    let Some(requested) = output_path else {
        return Ok(());
    };
    // As the server's path join does: drop empty and `.` segments, resolve `..`.
    let normalize = |path: &str| {
        let mut parts: Vec<&str> = Vec::new();
        for segment in path.split('/') {
            match segment {
                "" | "." => {}
                ".." => {
                    parts.pop();
                }
                name => parts.push(name),
            }
        }
        parts.join("/")
    };
    let folder = normalize(requested);
    // The repository root holds every path, so there is nothing to tell apart.
    if folder.is_empty() {
        return Ok(());
    }

    if let Some(stray) = generated
        .into_iter()
        .find(|path| !normalize(path).starts_with(&format!("{folder}/")))
    {
        bail!(
            "this deployment's Cube version ignored --output-path: it generated {stray}, \
             outside {folder}. Upgrade before relying on --output-path"
        );
    }

    Ok(())
}

/// The same tell for `--name-prefix`: the server writes it into file names verbatim
/// (only the cube name is sanitized), so the file's last segments must start with it.
fn ensure_name_prefix_was_applied(name_prefix: &Option<String>, generated: &[&str]) -> Result<()> {
    let Some(prefix) = name_prefix
        .as_deref()
        .filter(|prefix| !prefix.is_empty())
        // The server's path join rewrites `//`, `.` and `..`, so only plain folder
        // names before the last `/` leave the prefix recognisable in the file name.
        .filter(|prefix| {
            let segments: Vec<&str> = prefix.split('/').collect();
            let (last, folders) = segments.split_last().expect("split yields one segment");
            folders
                .iter()
                .all(|s| !s.is_empty() && *s != "." && *s != "..")
                && *last != "."
                && *last != ".."
        })
    else {
        return Ok(());
    };
    let segments = prefix.matches('/').count() + 1;

    if let Some(stray) = generated.iter().find(|path| {
        let parts: Vec<&str> = path.split('/').filter(|part| !part.is_empty()).collect();
        !parts[parts.len().saturating_sub(segments)..]
            .join("/")
            .starts_with(prefix)
    }) {
        bail!(
            "this deployment's Cube version ignored --name-prefix: it generated {stray} \
             without the prefix {prefix}. Upgrade before relying on --name-prefix"
        );
    }

    Ok(())
}

fn ensure_overrides_were_applied(overrides: &Overrides, generated: &[&str]) -> Result<()> {
    ensure_output_path_was_applied(&overrides.output_path, generated.iter().copied())?;
    ensure_name_prefix_was_applied(&overrides.name_prefix, generated)
}

/// The files a generate run produced, as (path, content) in the order returned.
///
/// Polled because a run that has just reported COMPLETED is still closing and can
/// answer 404 for a moment. That matters more here than for the result read: these
/// files are held only briefly, so taking an early 404 as the answer loses the
/// whole output of the run.
///
/// An ANSWER, empty or not, ends the poll — only absence is "not yet". Spinning on
/// a legitimately empty response would report a 30s timeout for a condition the
/// server stated immediately.
async fn fetch_generated_files(
    api: &Client,
    deployment: i64,
    sync_job_id: &str,
    poll: Duration,
) -> Result<Vec<(String, String)>> {
    let path = format!("{}/{}/generated-files", base(deployment), sync_job_id);

    let payload = wait::poll(
        Wait::new(
            "dbt generated files",
            RESULT_FETCH_TIMEOUT,
            poll.min(RESULT_FETCH_POLL_MAX),
        )
        .advising_nothing(),
        || async {
            match api.get_optional(&path, &Vec::new()).await? {
                Some(payload) => Ok(Progress::Done(payload)),
                None => Ok(Progress::Waiting("files not available yet".to_string())),
            }
        },
    )
    .await?;

    let files = util::read_generated_files(&payload, &format!("dbt sync {sync_job_id}"))?;

    if files.is_empty() {
        bail!(
            "dbt sync {sync_job_id} generated no cubes. Most likely its manifest had no \
             models to convert, or the deployment's pull options filtered them all out. \
             (Generated files are also dropped a while after a run finishes.)"
        );
    }

    Ok(files)
}

/// A completed sync's result. Polled: the run is still closing when its status says
/// COMPLETED, so a missing result means "not yet" rather than an answer.
async fn fetch_result(
    api: &Client,
    deployment: i64,
    sync_job_id: &str,
    poll: Duration,
) -> Result<Value> {
    let path = format!("{}/{sync_job_id}/result", base(deployment));

    wait::poll(
        Wait::new(
            "dbt sync result",
            RESULT_FETCH_TIMEOUT,
            poll.min(RESULT_FETCH_POLL_MAX),
        )
        .advising_nothing(),
        || async {
            match available_result(api.get_optional(&path, &Vec::new()).await?) {
                Some(result) => Ok(Progress::Done(result)),
                _ => Ok(Progress::Waiting("result not available yet".to_string())),
            }
        },
    )
    .await
}

/// The `--json` document for a generate run.
///
/// `sync --wait` sets the precedent that the machine path carries at least what
/// the human path prints. What a pipeline actually needs here is the file list —
/// so it can `git add` exactly what was generated — and the start payload alone
/// carries none of it.
fn generate_json(
    started: &Value,
    out: &str,
    files: &[(String, String)],
    outcome: &str,
    differing: &[(String, &str)],
) -> Value {
    let paths: Vec<Value> = files
        .iter()
        .map(|(path, _)| Value::String(path.clone()))
        .collect();

    let mut doc = serde_json::Map::new();
    doc.insert(
        "syncJobId".to_string(),
        Value::String(output::field(started, "syncJobId")),
    );
    doc.insert("outputDir".to_string(), Value::String(out.to_string()));
    doc.insert("outcome".to_string(), Value::String(outcome.to_string()));
    doc.insert("fileCount".to_string(), Value::from(files.len()));
    doc.insert("files".to_string(), Value::Array(paths));

    if !differing.is_empty() {
        // Keyed the way `files` is — project-relative, as the server named them — so a
        // gate can join the two arrays, and branch on `status` instead of matching an
        // English suffix.
        doc.insert(
            "differing".to_string(),
            Value::Array(
                differing
                    .iter()
                    .map(|(path, status)| serde_json::json!({"path": path, "status": status}))
                    .collect(),
            ),
        );
    }

    Value::Object(doc)
}

/// A pre-manifest server accepts the unknown fields, then silently starts a Git sync.
/// Start/status do not carry a source, so require the synchronously recorded history
/// row's discriminator before reporting success. History is ordered newest-first.
fn ensure_manifest_source(history: &Value, sync_job_id: &str) -> Result<()> {
    let runs = output::items(history);
    let Some(run) = runs
        .iter()
        .find(|run| output::field(run, "syncJobId") == sync_job_id)
    else {
        bail!("dbt sync {sync_job_id} was not found among the 100 most recent syncs");
    };

    let source = output::field(run, "source");
    if source == "manifest" {
        return Ok(());
    }

    let report = if util::is_blank(&source) {
        "did not report a source at all".to_string()
    } else {
        format!("reported source `{source}` instead of `manifest`")
    };
    bail!(
        "this Cube tenant did not confirm dbt manifest upload support: dbt sync \
         {sync_job_id} {report}; update the tenant before retrying with `--manifest`"
    )
}

async fn verify_manifest_source(api: &Client, deployment: i64, sync_job_id: &str) -> Result<()> {
    let query = vec![("first".to_string(), "100".to_string())];
    api.get(&base(deployment), &query)
        .await
        .and_then(|history| ensure_manifest_source(&history, sync_job_id))
        .with_context(|| {
            format!(
                "dbt sync {sync_job_id} was started, but the CLI could not confirm it used the \
                 uploaded manifest. Cancel the in-flight sync with `cube dbt cancel \
                 {deployment} {}`. Source verification requires `SchemaRead` access",
                util::shell_quote(sync_job_id)
            )
        })
}

/// The status values that end a sync. Everything else — including a value this
/// build has never heard of — means "still working", so a new stage server-side
/// cannot make an older CLI declare a sync finished.
const COMPLETED: &str = "COMPLETED";
const FAILED: &str = "FAILED";

/// How long to tolerate "no such sync" before giving up on it.
///
/// A sync is briefly invisible right after it starts, so a poll loop has to accept
/// 404 for a moment. It must not accept it forever, or a mistyped id would wait out
/// the whole timeout instead of saying what was wrong.
///
/// Measured in TIME, not polls: `--poll` is the user's dial for responsiveness, and
/// counting attempts would silently shrink this window to six seconds for anyone
/// who tightened it to `--poll 1s`.
const MISSING_GRACE: Duration = Duration::from_secs(60);

/// Budget for reading the result of a sync that has already reported COMPLETED.
/// Short on purpose: nothing is being waited for here, it only buys enough room to
/// ride out a transient failure on the gate's final request.
const RESULT_FETCH_TIMEOUT: Duration = Duration::from_secs(30);
const RESULT_FETCH_POLL_MAX: Duration = Duration::from_secs(5);

/// One line summarising a status payload, for progress output.
///
/// Every field is normalised on the way in, not just compared as if it were. This label
/// is `poll`'s dedupe key, so a value that alternates between two spellings of one thing
/// — `"BUILDING"` and `"BUILDING "` — makes two keys, and a fifteen-minute sync prints a
/// line per poll instead of the handful the loop exists to produce. Nothing here is ever
/// acted on, only shown and compared, so normalising costs nothing: the opposite of the
/// branch names, which print untrimmed precisely because a command addresses them.
fn status_label(status: &Value) -> String {
    let state = util::status_of(status, "status");
    // `one_line`, not `trim`: `trim` only takes whitespace off the ENDS, so an interior
    // newline still breaks the one-line promise and an unbounded message is reproduced in
    // full on every change. `deployments`' label has been capped for both reasons since it
    // was written; this is the same loop's other waiter. `COMPLAINT_LIMIT`, because a
    // label repeats and dedupes — a terminal reason is the one that earns the long budget.
    let stage = util::one_line(
        &output::field(status, "progress.stage"),
        util::COMPLAINT_LIMIT,
    );
    // Through the same rule, despite being a number: `output::field` stringifies whatever
    // arrived, so a server sending it as a STRING can put whitespace in it — which is the
    // shape the test fixture below uses. Exempting one field would make the label's
    // one-line guarantee depend on another field's type.
    let percent = util::one_line(
        &output::field(status, "progress.percentComplete"),
        util::COMPLAINT_LIMIT,
    );
    let message = util::one_line(
        &output::field(status, "progress.message"),
        util::COMPLAINT_LIMIT,
    );

    // `is_blank`, not `is_empty`: blanks would add empty brackets, a bare `%`, or a dash
    // with nothing after it.
    let mut label = if util::is_blank(&stage) || stage == state {
        state
    } else {
        format!("{state} ({stage})")
    };
    if !util::is_blank(&percent) {
        label.push_str(&format!(" {percent}%"));
    }
    if !util::is_blank(&message) {
        label.push_str(&format!(" — {message}"));
    }

    label
}

fn print_status(json: bool, status: &Value) {
    if json {
        output::print_json(status);
    } else {
        println!("{}", status_label(status));
    }
}

fn print_result(json: bool, result: &Value) {
    if json {
        output::print_json(result);
        return;
    }
    let files = output::items(result.get("generatedFiles").unwrap_or(&Value::Null));
    output::success(&format!(
        "Generated {} cube(s) in {} file(s) in {}ms",
        output::field(result, "cubeCount"),
        files.len(),
        output::field(result, "durationMs")
    ));
    for file in files {
        println!("{}", output::field(&file, "path"));
    }
}

/// Each sync deliberately creates a FRESH branch which outlives the command, so a job
/// running per pull request accumulates them — say so, and name the command that removes
/// one, rather than let them pile up unnoticed. Printed from every path that ends well and
/// speaks to a human — never into `--json`, where a document is no place for advice —
/// through one function so they can't drift into saying different things.
///
/// `sync_created_it` is false when the caller passed `--branch`: the branch is then
/// theirs, may be long-lived, and this sync didn't create it, so a filled-in
/// `delete-branch` would be pointing at their own branch.
fn print_prune_hint(sync_created_it: bool, deployment: i64, branch_name: &str) {
    if sync_created_it {
        let branch_name = util::branch_or_placeholder(branch_name);
        println!(
            "The branch is not removed automatically — prune it with \
             `cube data-model delete-branch {deployment} {}` \
             when you're done.",
            util::shell_quote(&branch_name)
        );
    }
}

/// The error a terminal FAILED leaves behind, from both wait paths through one function
/// so the two cannot drift.
///
/// Two sentences, because the reason alone is not the whole answer. The first is the
/// workflow's own words, which is what a human reading a failed job wants — collapsed
/// like the build failure in `deployments`, since a dbt reason is a compile or warehouse
/// error that arrives multi-line and `main` renders an anyhow chain on one line with
/// `{err:#}`; and `is_blank` rather than `is_empty`, because a reason of blanks would
/// fill the slot without answering it on the one line somebody reads when the gate goes
/// red. The second says WHICH PHASE produced it, which is the difference between a red
/// CI step that explains itself and one that only says "dbt sync failed" — and it earns
/// its place most in exactly the case the first sentence cannot fill.
///
/// In the message rather than printed beside it, so it survives `--json` (where advice
/// has no place in the document, but stderr still carries it into the job log) and lands
/// after the reason rather than above it. The only signal a gate itself needs is still
/// the non-zero exit.
fn failure(deployment: i64, sync_job_id: &str, status: &Value) -> anyhow::Error {
    let error = util::one_line(&output::field(status, "error"), util::REASON_LIMIT);
    let reason = if util::is_blank(&error) {
        "(no reason reported)"
    } else {
        &error
    };

    anyhow::anyhow!(
        "dbt sync {sync_job_id} failed: {reason}. See which phase failed with \
         `cube dbt logs {deployment} {}`",
        util::shell_quote(sync_job_id)
    )
}

/// A `durationMs` rendered as time, because a sync runs for minutes and `912345` is
/// not a thing anyone reads off a table.
///
/// Anything that is not a plain count of milliseconds is passed through untouched:
/// blank stays blank, and a value this build cannot parse is shown as it arrived
/// rather than turned into a confident `0s`.
fn human_duration_ms(raw: &str) -> String {
    let raw = raw.trim();
    let ms = match raw.parse::<u64>() {
        Ok(ms) => ms,
        // A whole number of milliseconds that arrived as a float (`912345.0`) is still
        // a duration; a negative or non-numeric one is not, and falls through.
        //
        // Bounded, not merely non-negative: an `as` cast SATURATES, so `1e30` would
        // otherwise render as a confident five-billion-hour duration instead of passing
        // through as the nonsense it is.
        Err(_) => match raw.parse::<f64>() {
            Ok(value) if value.is_finite() && value >= 0.0 && value < u64::MAX as f64 => {
                value.round() as u64
            }
            _ => return raw.to_string(),
        },
    };

    let seconds = ms / 1000;
    let (minutes, seconds) = (seconds / 60, seconds % 60);
    let (hours, minutes) = (minutes / 60, minutes % 60);
    match (hours, minutes) {
        (0, 0) if ms < 1000 => format!("{ms}ms"),
        (0, 0) => format!("{seconds}s"),
        (0, _) => format!("{minutes}m {seconds}s"),
        _ => format!("{hours}h {minutes}m"),
    }
}

/// The columns of `history`, paired with the row `history_row` builds — the two are
/// positional, so they are declared next to each other and a test holds them the same
/// width.
const HISTORY_COLUMNS: [&str; 7] = [
    "SYNC JOB ID",
    "STATUS",
    "TRIGGER",
    "SOURCE",
    "STARTED",
    "DURATION",
    "BRANCH",
];

/// The column a row has to fill to be usable at all: without an id, nothing in it can
/// be passed to `logs` or `result`.
const ID_COLUMN: usize = 0;

/// One run as a table row, under the names the list endpoint publishes.
///
/// The columns are the seven a run is identified and judged by; the rest of the record —
/// `gitRef`, `failedPhase`, `lastStage`, per-phase timings, manifest counts — is in
/// `--json`, which is where a table would stop being one.
fn history_row(run: &Value) -> Vec<String> {
    // Every cell through `one_cell`: these are server strings landing in a laid-out
    // table, where an interior newline breaks the row and an unbounded value pushes the
    // other columns off the screen. Padding goes with them, so a `COMPLETED ` cannot sit
    // beside a `COMPLETED` and read as two outcomes.
    let cell = |field: &str| util::one_cell(&output::field(run, field));

    vec![
        cell("syncJobId"),
        // Five values here, not the two the status endpoint calls terminal: a listed run
        // can also be CANCELLED or UNKNOWN, and nothing in this command acts on them —
        // it shows what the row says.
        cell("status"),
        cell("trigger"),
        cell("source"),
        cell("startedAt"),
        // `durationMs` ONLY — never `completedAt` minus `startedAt`. Those two stamps
        // are written by different processes, so their difference can disagree with the
        // server's own figure and, for a run that fails moments after starting, be
        // negative. A run that reports no `durationMs` gets an empty cell, which is the
        // honest answer; a computed one would be a plausible wrong number.
        human_duration_ms(&cell("durationMs")),
        cell("branchName"),
    ]
}

/// One line of a sync's timeline, read out of whichever fields the entry carried.
///
/// Reading is separated from printing so it can be tested: colour is applied at the
/// call site, where the terminal is, and asserting on ANSI escapes would test
/// owo-colors rather than this.
struct LogEntry {
    /// When it happened; blank when the entry did not say.
    time: String,
    /// The phase it belongs to. Blank stays blank rather than becoming empty brackets,
    /// for the same reason `status_label` does not print them either.
    phase: String,
    /// How long that phase took, on the lines that measure one — the timings are half
    /// of what makes this a timeline rather than a list of remarks.
    duration: String,
    message: String,
    /// Whether this entry is a failure, so the line can be red. A level this build
    /// does not recognise leaves it plain: colouring an unknown level red would
    /// announce a failure the server never reported.
    error: bool,
}

fn log_entry(value: &Value) -> LogEntry {
    LogEntry {
        time: util::one_cell(&output::field(value, "timestamp")),
        phase: util::one_cell(&output::field(value, "phase")),
        duration: human_duration_ms(&util::one_cell(&output::field(value, "durationMs"))),
        // Kept whole, unlike the prefix beside it and the poll label's `one_line`: this
        // is the failure text itself, printed once, and a dbt compile error means its
        // line breaks. Collapsing them would apply the label's rule where it does harm —
        // so the control characters `one_line` would have taken with the newlines are
        // dropped deliberately instead.
        message: util::printable(output::field(value, "message").trim_end()),
        // `error` is the level the endpoint documents beside `info`. The other two cost
        // nothing and lean the safe way: colour is not a decision anything acts on, so a
        // level this build has not met yet is better red than silently ordinary.
        error: matches!(
            output::field(value, "level")
                .trim()
                .to_ascii_uppercase()
                .as_str(),
            "ERROR" | "FATAL" | "CRITICAL"
        ),
    }
}

/// A failure's text is red wherever it lands, the raw-entry fallback below included:
/// the entry this build understood least is the last place to drop the signal that it
/// is a failure.
fn paint_failure(text: String, error: bool) -> String {
    if error {
        text.red().to_string()
    } else {
        text
    }
}

/// One rendered line of the timeline.
///
/// The colour lives here rather than at the call site, next to the choice of what to
/// show: the fallback below has to drop a prefix as well as swap the text, and those
/// are one decision rather than two.
fn log_line(value: &Value) -> String {
    let LogEntry {
        time,
        phase,
        duration,
        message,
        error,
    } = log_entry(value);

    // The text is why somebody ran this command, so an entry this build cannot find it
    // in is shown as it arrived rather than dropped — and on its own: the raw JSON
    // already carries the timestamp and the phase that would otherwise prefix it, and
    // `serde_json` escapes the control characters `printable` exists to drop.
    if util::is_blank(&message) {
        return paint_failure(value.to_string(), error);
    }

    let mut parts = Vec::new();
    if !util::is_blank(&time) {
        parts.push(time.dimmed().to_string());
    }
    // The phase and its timing share one bracket — metadata on one side, the line's own
    // text on the other, so a multi-line failure is not interrupted by either. Whichever
    // of the two is missing is simply absent: no empty brackets, for the reason
    // `status_label` prints none, and no bare parenthesis where a timing would go.
    let labels: Vec<String> = [phase, duration]
        .into_iter()
        .filter(|label| !util::is_blank(label))
        .collect();
    if !labels.is_empty() {
        parts.push(format!("[{}]", labels.join(" ")).cyan().to_string());
    }
    parts.push(paint_failure(message, error));

    parts.join(" ")
}

/// A result is available only when it is a non-empty object. Some deployments return
/// `200 null` or `{}` while the completed workflow is still publishing its result.
fn available_result(result: Option<Value>) -> Option<Value> {
    result.filter(|value| value.as_object().is_some_and(|object| !object.is_empty()))
}

/// The `--wait --json` document: one object carrying BOTH halves a caller needs —
/// which branch to compile next, and how the sync ended. Waiting otherwise forced a
/// choice between the start payload (which names the branch) and the result (which
/// does not), and a CI job needs both.
fn wait_json(started: &Value, status: &Value, branch_name: &str, result: Option<&Value>) -> Value {
    serde_json::json!({
        "syncJobId": output::field(started, "syncJobId"),
        "workflowId": output::field(started, "workflowId"),
        // Raw, unlike the human-facing messages: a gate reads this field and acts on it,
        // so an empty string it can test for beats a placeholder it would try to use.
        "branchName": branch_name,
        // Normalised, unlike `branchName` above, and for the reason that rule gives: a
        // gate ACTS on a branch name, so an empty string it can test for beats a
        // placeholder it would use — while a status is only ever compared. Raw here would
        // mean a gate copying the CLI's own check (`.status == "COMPLETED"`) failing on a
        // value the CLI had just accepted as terminal.
        "status": util::status_of(status, "status"),
        "error": status.get("error").cloned().unwrap_or(Value::Null),
        "result": result.cloned().unwrap_or(Value::Null),
    })
}

/// Poll until the sync reaches a terminal state, reporting movement as it goes.
/// Returns the terminal status payload; a FAILED sync is returned, not raised, so
/// the caller decides what a failure means for its own exit.
async fn wait_for_sync(
    api: &Client,
    deployment: i64,
    sync_job_id: &str,
    timeout: Duration,
    interval: Duration,
) -> Result<Value> {
    let path = format!("{}/{}", base(deployment), sync_job_id);
    // A Cell, not a plain variable: the poll closure hands back a future that
    // borrows what it captures, and a mutable capture would make each call borrow
    // the closure itself — which the borrow checker rejects even though the calls
    // are strictly sequential.
    let missing_since = std::cell::Cell::new(None::<Instant>);

    wait::poll(Wait::new("dbt sync", timeout, interval), || async {
        let Some(status) = api.get_optional(&path, &Vec::new()).await? else {
            let since = missing_since.get().unwrap_or_else(Instant::now);
            missing_since.set(Some(since));
            if since.elapsed() > MISSING_GRACE {
                bail!(
                    "no dbt sync {sync_job_id} on deployment {deployment}. It may belong \
                     to another deployment, have aged out, or this tenant may not serve \
                     the dbt-sync endpoints yet"
                );
            }

            return Ok(Progress::Waiting("starting".to_string()));
        };
        missing_since.set(None);

        let state = util::status_of(&status, "status");
        if state == COMPLETED || state == FAILED {
            return Ok(Progress::Done(status));
        }

        Ok(Progress::Waiting(status_label(&status)))
    })
    .await
}

pub async fn command(args: Args, ctx: &Ctx) -> Result<()> {
    let api = ctx.api()?;
    match args.cmd {
        Cmd::Sync {
            deployment,
            r#ref,
            manifest,
            branch,
            overrides,
            wait,
            timeout,
            poll,
        } => {
            let manifest_requested = manifest.is_some();
            let manifest = manifest.as_deref().map(read_manifest).transpose()?;
            let body = start_body(&branch, &r#ref, manifest, &overrides);
            let started = api.post(&base(deployment), Some(&body)).await?;
            let sync_job_id = output::field(&started, "syncJobId");
            if manifest_requested {
                if util::is_blank(&sync_job_id) {
                    bail!(
                        "Cube started the dbt manifest sync but did not return a sync job id, \
                         so its source could not be verified"
                    );
                }
                verify_manifest_source(&api, deployment, &sync_job_id).await?;
            }

            let branch_name = output::field(&started, "branchName");
            // Every message below says which branch, and a payload that named none would
            // otherwise leave a hole mid-sentence. The raw value stays for the two things
            // that must act on it rather than print it: the ref comparison, and the
            // `--wait` document a gate reads.
            let shown = util::branch_or_placeholder(&branch_name);

            if !wait {
                if overrides.output_path.is_some() || overrides.name_prefix.is_some() {
                    eprintln!(
                        "note: only --wait checks that this Cube Cloud applied --output-path / \
                         --name-prefix; check the branch before merging it"
                    );
                }
                if ctx.json {
                    output::print_json(&started);
                }

                if !ctx.json {
                    output::success(&format!("Started dbt sync {sync_job_id} on {shown}"));
                    println!(
                        "Watch it with `cube dbt status {deployment} {} --wait`, \
                         or re-run sync with --wait.",
                        util::shell_quote(&sync_job_id)
                    );
                    print_prune_hint(branch.is_none(), deployment, &branch_name);
                }

                return Ok(());
            }

            eprintln!("dbt sync {sync_job_id} started on {shown}");
            let status = wait_for_sync(&api, deployment, &sync_job_id, timeout, poll).await?;

            if util::status_of(&status, "status") == FAILED {
                if ctx.json {
                    output::print_json(&wait_json(&started, &status, &branch_name, None));
                }

                return Err(failure(deployment, &sync_job_id, &status));
            }

            // COMPLETED from here on, so the result is a value rather than a
            // possibility: a sync that produced none leaves through the `Err` branch
            // below. Handling the failure above rather than carrying an `Option` this
            // far is what makes that structural instead of merely true.
            //
            // Fold the result into the same command rather than making the caller ask
            // again.
            //
            // Through `wait::poll` for two reasons. Its transient tolerance covers
            // the LAST request of the gate, where a single 502 would otherwise fail a
            // job whose sync already succeeded. And an absent result is treated as
            // "not yet" rather than as an answer: a result is normally readable the
            // instant the status says COMPLETED, but not guaranteed to be — the run
            // is still closing, and a worker that can't answer for a moment yields a
            // 404. Returning `null` with exit 0 there would hand a gate a document
            // whose `result.generatedFiles` is missing, which is the one shape of
            // failure `--wait` exists to make loud.
            let result = {
                // No tail of its own. The default counsel to raise `--timeout` would be
                // wrong twice over — this budget is a const, and the sync has already
                // reported COMPLETED — but the recovery can't live here either: the
                // tail only reaches the reader on the TIMEOUT branch, while exhausted
                // retries and an immediate 401/500 are the likelier failures. So the
                // context below carries it for every outcome, and this stays silent so
                // the timeout branch doesn't print it twice (`main` renders the chain
                // with `{err:#}`, joining links with ": ").
                let fetched = fetch_result(&api, deployment, &sync_job_id, poll).await;

                match fetched {
                    Ok(result) => result,
                    Err(err) => {
                        // Still emit the document: the sync itself succeeded, and the
                        // branch name in it is what a caller needs to carry on with.
                        if ctx.json {
                            output::print_json(&wait_json(&started, &status, &branch_name, None));
                        }

                        // Carries the recovery for EVERY way the read can fail, not
                        // just the timeout: the branch exists and the cubes are
                        // committed, so a caller can read the result separately and
                        // carry on.
                        return Err(err.context(format!(
                            "dbt sync {sync_job_id} completed on {shown}, but its result \
                             could not be read. The sync itself succeeded — read the result with \
                             `cube dbt result {deployment} {}`",
                            util::shell_quote(&sync_job_id)
                        )));
                    }
                }
            };

            let generated = output::items(result.get("generatedFiles").unwrap_or(&Value::Null));
            let generated: Vec<&str> = generated
                .iter()
                .filter_map(|file| file.get("path")?.as_str())
                .collect();
            if let Err(err) = ensure_overrides_were_applied(&overrides, &generated) {
                let err = err.context(format!(
                    "dbt sync {sync_job_id} committed its cubes to {shown} anyway; don't merge it"
                ));
                if ctx.json {
                    // The document alone must say so: a gate that reads only `.branchName`
                    // would otherwise pick up the branch the error says not to merge.
                    let mut doc = wait_json(&started, &status, &branch_name, Some(&result));
                    doc["error"] = Value::String(format!("{err:#}"));
                    output::print_json(&doc);
                }

                return Err(err);
            }

            if ctx.json {
                output::print_json(&wait_json(&started, &status, &branch_name, Some(&result)));
            } else {
                output::success(&format!("dbt sync {sync_job_id} completed on {shown}"));
                print_result(false, &result);
                // Waiting doesn't clean up either, and this is the form the docs teach —
                // so the interactive user who waits hears what the one who doesn't
                // already heard. Not on the FAILED path above: a branch that failed is
                // kept deliberately, as the evidence for why.
                print_prune_hint(branch.is_none(), deployment, &branch_name);
            }
        }
        Cmd::Generate {
            deployment,
            manifest,
            out,
            overrides,
            check,
            timeout,
            poll,
        } => {
            let manifest = read_manifest(&manifest)?;
            let defined_metrics = defined_metric_ids(&manifest);
            let started = api
                .post(
                    &base(deployment),
                    Some(&generate_body(manifest, &overrides)),
                )
                .await?;

            let sync_job_id = output::field(&started, "syncJobId");
            if util::is_blank(&sync_job_id) {
                bail!("Cube started the dbt generate run but did not return a sync job id");
            }

            // Both guards before waiting: each catches a server that accepted the
            // request and is doing something other than what was asked, and finding
            // that out after a 30-minute wait helps nobody.
            ensure_nothing_was_committed(&started)?;
            verify_manifest_source(&api, deployment, &sync_job_id).await?;

            eprintln!("dbt generate {sync_job_id} started");
            let status = wait_for_sync(&api, deployment, &sync_job_id, timeout, poll).await?;

            // The two failures BELOW emit a `--json` document, the way `sync --wait` does:
            // on either, the syncJobId is the only machine-readable trace of the run, and
            // it is what a pipeline needs to call `dbt logs`.
            //
            // Not an invariant for the whole command. The wait above it fails silently,
            // matching `sync --wait`; so do the write failures further down, where the
            // tree is PARTIALLY written and `outcome: "failed"` would be a lie — telling
            // that apart needs an outcome this command does not have yet.
            let failed_json = || generate_json(&started, &out, &[], "failed", &[]);

            if util::status_of(&status, "status") == FAILED {
                if ctx.json {
                    output::print_json(&failed_json());
                }

                return Err(failure(deployment, &sync_job_id, &status));
            }

            let files = match fetch_generated_files(&api, deployment, &sync_job_id, poll).await {
                Ok(files) => files,
                Err(err) => {
                    if ctx.json {
                        output::print_json(&failed_json());
                    }

                    return Err(err);
                }
            };
            let generated: Vec<&str> = files.iter().map(|(path, _)| path.as_str()).collect();
            if let Err(err) = ensure_overrides_were_applied(&overrides, &generated) {
                if ctx.json {
                    output::print_json(&failed_json());
                }

                return Err(err.context("nothing was written"));
            }
            let root = Path::new(&out);

            if let Err(err) = ensure_generate_keeps_metrics(
                &api,
                deployment,
                &sync_job_id,
                poll,
                root,
                &files,
                &defined_metrics,
            )
            .await
            {
                if ctx.json {
                    output::print_json(&failed_json());
                }

                return Err(err.context("nothing was written"));
            }

            if check {
                let differing = util::differing_files(root, &files)?;

                if !differing.is_empty() {
                    if ctx.json {
                        output::print_json(&generate_json(
                            &started,
                            &out,
                            &files,
                            "differing",
                            &differing,
                        ));
                    } else {
                        for (path, status) in &differing {
                            let phrase = match *status {
                                "missing" => "is missing",
                                other => other,
                            };
                            eprintln!("  {} {phrase}", root.join(path).display());
                        }
                    }

                    bail!(
                        "{} of {} generated file(s) do not match what is committed. Re-run \
                         without --check to write them, then commit the result",
                        differing.len(),
                        files.len()
                    );
                }

                if ctx.json {
                    output::print_json(&generate_json(&started, &out, &files, "matched", &[]));
                } else {
                    output::success(&format!(
                        "all {} generated file(s) match what is committed",
                        files.len()
                    ));
                }

                return Ok(());
            }

            let targets = util::write_files(root, &files)?;

            if ctx.json {
                output::print_json(&generate_json(&started, &out, &files, "written", &[]));
            } else {
                output::success(&format!(
                    "wrote {} generated file(s) under {}",
                    targets.len(),
                    root.display()
                ));
                for target in &targets {
                    println!("  {}", target.display());
                }
                println!(
                    "Nothing was committed — review and commit these through your own workflow."
                );
            }
        }
        Cmd::Status {
            deployment,
            sync_job_id,
            wait,
            timeout,
            poll,
        } => {
            if wait {
                let status = wait_for_sync(&api, deployment, &sync_job_id, timeout, poll).await?;
                print_status(ctx.json, &status);
                if util::status_of(&status, "status") == FAILED {
                    return Err(failure(deployment, &sync_job_id, &status));
                }

                return Ok(());
            }

            let query: Query = Vec::new();
            let path = format!("{}/{sync_job_id}", base(deployment));
            match api.get_optional(&path, &query).await? {
                Some(status) => print_status(ctx.json, &status),
                None => bail!(
                    "no dbt sync {sync_job_id} on deployment {deployment} \
                     (it may not be visible yet, belong to another deployment, or have aged out)"
                ),
            }
        }
        Cmd::Result {
            deployment,
            sync_job_id,
        } => {
            let path = format!("{}/{sync_job_id}/result", base(deployment));
            match available_result(api.get_optional(&path, &Vec::new()).await?) {
                Some(result) => print_result(ctx.json, &result),
                // A running sync, `200 null`, and `{}` all mean "not available yet".
                None => bail!(
                    "no result for dbt sync {sync_job_id} yet — check \
                     `cube dbt status {deployment} {}`",
                    util::shell_quote(&sync_job_id)
                ),
            }
        }
        Cmd::Logs {
            deployment,
            sync_job_id,
        } => {
            let path = format!("{}/{sync_job_id}/logs", base(deployment));
            // 404 is the tenant answering rather than a transport failure, and the three
            // things it can mean are all actionable — so say them, the way `status` does,
            // instead of leaving a bare status line to be interpreted.
            let Some(res) = api.get_optional(&path, &Vec::new()).await? else {
                bail!(
                    "no logs for dbt sync {sync_job_id} on deployment {deployment}. It may \
                     belong to another deployment, have aged out, or this tenant may not \
                     serve the dbt sync history endpoints yet"
                );
            };

            if ctx.json {
                output::print_json(&res);

                return Ok(());
            }

            let entries = output::items(&res);
            if entries.is_empty() {
                // Not a failure: a sync that has only just started has no timeline yet.
                eprintln!("{}", "No log entries".dimmed());

                return Ok(());
            }

            for entry in entries {
                println!("{}", log_line(&entry));
            }
        }
        Cmd::History {
            deployment,
            status,
            trigger,
            first,
            after,
        } => {
            let mut query = Vec::new();
            // Sent as given, unchecked against a list: the two vocabularies are the
            // server's, and a filter this build has not heard of is one the server can
            // still honour, where a list hard-coded here would refuse a run this tenant
            // has. Only the empty string is refused, and at parse time — `push` does not
            // drop it, it sends `status=`, and what that selects is not ours to guess.
            //
            // The case is the server's as well, and the two vocabularies do not share it
            // — statuses upper, triggers lower. Hence the help spelling both out and
            // saying so: a mis-cased value is the one mistake that may come back as an
            // empty table rather than as a complaint, and an empty table reads as an
            // answer.
            util::push(&mut query, "status", &status);
            util::push(&mut query, "trigger", &trigger);
            util::push(&mut query, "first", &first);
            util::push(&mut query, "after", &after);
            let Some(res) = api.get_optional(&base(deployment), &query).await? else {
                bail!(
                    "no dbt sync history for deployment {deployment}. The deployment may \
                     not exist or may not be visible to this credential, or this tenant \
                     may not serve the dbt sync history endpoints yet"
                );
            };

            if ctx.json {
                output::print_json(&res);

                return Ok(());
            }

            let rows: Vec<Vec<String>> = output::items(&res).iter().map(history_row).collect();
            // A page whose rows name no sync at all is one this build could not read:
            // every run has an id, and a row without one cannot be passed on to `logs` or
            // `result` either. Printed as blanks it would read as "these syncs are empty"
            // rather than "this CLI did not understand them", so say so and point at
            // `--json`, which answers whatever the columns cannot name.
            //
            // Keyed on the id rather than on every cell being blank, which a single
            // filled column was enough to defeat. It still does not claim to catch ONE
            // renamed field: a column of blanks beside filled ones is visible on its own,
            // and a warning per column would fire on every legitimately empty one.
            if !rows.is_empty() && rows.iter().all(|row| util::is_blank(&row[ID_COLUMN])) {
                eprintln!(
                    "warning: these sync rows name no sync job id — re-run with --json, \
                     or update the CLI with `cube update`"
                );
            }
            output::table(&HISTORY_COLUMNS, rows);
        }
        Cmd::Cancel {
            deployment,
            sync_job_id,
        } => {
            let res = api
                .delete(&format!("{}/{sync_job_id}", base(deployment)), None)
                .await?;
            if ctx.json {
                output::print_json(&res);
            } else {
                output::success(&format!("Cancelled dbt sync {sync_job_id}"));
            }
        }
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    /// The cell a named column holds, so a test names the column rather than an index
    /// that a reordering would quietly point somewhere else.
    fn cell(row: &[String], column: &str) -> String {
        let index = HISTORY_COLUMNS
            .iter()
            .position(|header| *header == column)
            .unwrap_or_else(|| panic!("no {column} column"));

        row[index].clone()
    }

    #[test]
    fn a_history_row_fills_every_column() {
        // Positional, so a column added to one and not the other would shift every cell
        // after it into the wrong header.
        let row = history_row(&json!({}));
        assert_eq!(row.len(), HISTORY_COLUMNS.len());
        assert!(row.iter().all(|value| value.is_empty()));
        // And the column `history`'s warning reads is the one it means.
        assert_eq!(HISTORY_COLUMNS[ID_COLUMN], "SYNC JOB ID");
    }

    #[test]
    fn a_run_renders_the_record_the_list_endpoint_publishes() {
        let run = json!({
            "syncJobId": "abc", "deploymentId": 42, "status": "COMPLETED", "trigger": "api",
            "source": "manifest",
            "branchName": "dbt-sync/main-1", "gitRef": "feature/orders",
            "startedAt": "2026-08-24T10:00:00Z", "completedAt": "2026-08-24T10:15:12Z",
            "durationMs": 912_345, "stats": { "cubeCount": 12 }
        });
        assert_eq!(
            history_row(&run),
            vec![
                "abc",
                "COMPLETED",
                "api",
                "manifest",
                "2026-08-24T10:00:00Z",
                "15m 12s",
                "dbt-sync/main-1"
            ]
        );
        // A run still in flight reports no duration and no branch of its own yet; the
        // cells it cannot fill stay empty rather than being derived from its stamps.
        let running = json!({
            "syncJobId": "abc", "status": "RUNNING", "trigger": "webhook",
            "startedAt": "2026-08-24T10:00:00Z", "durationMs": null, "completedAt": null
        });
        assert_eq!(cell(&history_row(&running), "DURATION"), "");
        assert_eq!(cell(&history_row(&running), "STATUS"), "RUNNING");
        // The two values a listed run can carry that the status endpoint never reports:
        // nothing here acts on a status, so they pass through as they arrived.
        for status in ["CANCELLED", "UNKNOWN"] {
            let row = history_row(&json!({"syncJobId": "abc", "status": status}));
            assert_eq!(cell(&row, "STATUS"), status);
        }
        // And a padded status names the state it reports, like everywhere else here.
        assert_eq!(
            cell(&history_row(&json!({"status": " FAILED\n"})), "STATUS"),
            "FAILED"
        );
    }

    #[test]
    fn a_manifest_start_payload_selects_the_manifest_source() {
        let manifest = json!({
            "metadata": { "dbt_schema_version": "https://schemas.getdbt.com/dbt/manifest/v12.json" },
            "nodes": {}
        });
        assert_eq!(
            start_body(
                &Some("review".to_string()),
                &None,
                Some(manifest.clone()),
                &Overrides::default()
            ),
            json!({
                "branchName": "review",
                "source": "manifest",
                "manifest": manifest
            })
        );

        // The existing call remains byte-for-byte the old shape. The server defaults an
        // omitted source to git, which keeps this CLI compatible with older tenants.
        assert_eq!(
            start_body(
                &None,
                &Some("main".to_string()),
                None,
                &Overrides::default()
            ),
            json!({ "ref": "main" })
        );
    }

    #[test]
    fn a_manifest_start_must_be_confirmed_by_the_server() {
        assert!(ensure_manifest_source(
            &json!({ "items": [{
                "syncJobId": "sync-1",
                "source": "manifest"
            }]}),
            "sync-1"
        )
        .is_ok());

        let git = ensure_manifest_source(
            &json!({ "items": [{
                "syncJobId": "sync-2",
                "source": "git"
            }]}),
            "sync-2",
        )
        .expect_err("a Git fallback must fail immediately");
        assert_eq!(
            git.to_string(),
            "this Cube tenant did not confirm dbt manifest upload support: dbt sync sync-2 \
             reported source `git` instead of `manifest`; update the tenant before retrying \
             with `--manifest`"
        );

        let missing =
            ensure_manifest_source(&json!({ "items": [{ "syncJobId": "sync-3" }] }), "sync-3")
                .expect_err("a row without a source must fail immediately");
        assert_eq!(
            missing.to_string(),
            "this Cube tenant did not confirm dbt manifest upload support: dbt sync sync-3 \
             did not report a source at all; update the tenant before retrying with \
             `--manifest`"
        );

        let absent = ensure_manifest_source(
            &json!({ "items": [{ "syncJobId": "another-sync", "source": "manifest" }] }),
            "sync-4",
        )
        .expect_err("an absent row must fail safely");
        assert_eq!(
            absent.to_string(),
            "dbt sync sync-4 was not found among the 100 most recent syncs"
        );
    }

    #[test]
    fn manifest_input_rejects_empty_paths_and_ref_combinations() {
        use clap::Parser as _;

        let empty = crate::Cli::try_parse_from(["cube", "dbt", "sync", "1", "--manifest", ""])
            .err()
            .expect("an empty manifest path should be rejected");
        assert!(empty.to_string().contains("an empty value"));

        let conflict = crate::Cli::try_parse_from([
            "cube",
            "dbt",
            "sync",
            "1",
            "--manifest",
            "-",
            "--ref",
            "main",
        ])
        .err()
        .expect("manifest and ref should conflict");
        assert!(conflict.to_string().contains("cannot be used with"));
    }

    #[test]
    fn a_generate_payload_asks_for_files_and_never_a_branch() {
        let manifest = json!({"metadata": {}, "nodes": {}});

        assert_eq!(
            generate_body(manifest.clone(), &Overrides::default()),
            json!({"source": "manifest", "output": "files", "manifest": manifest})
        );
    }

    #[test]
    fn per_run_overrides_reach_both_payloads() {
        let manifest = json!({"metadata": {}, "nodes": {}});
        let overrides = Overrides {
            output_path: Some("model/cubes/dbt/sales".to_string()),
            name_prefix: Some(String::new()),
        };

        assert_eq!(
            start_body(&None, &None, Some(manifest.clone()), &overrides),
            json!({
                "outputPath": "model/cubes/dbt/sales",
                "namePrefix": "",
                "source": "manifest",
                "manifest": manifest
            })
        );
        assert_eq!(
            generate_body(manifest.clone(), &overrides),
            json!({
                "source": "manifest",
                "output": "files",
                "outputPath": "model/cubes/dbt/sales",
                "namePrefix": "",
                "manifest": manifest
            })
        );
    }

    #[test]
    fn overrides_parse_on_sync_and_generate() {
        use clap::Parser as _;

        for cmd in ["sync", "generate"] {
            let cli = crate::Cli::try_parse_from([
                "cube",
                "dbt",
                cmd,
                "1",
                "--manifest",
                "-",
                "--output-path",
                "model/cubes/dbt/sales",
                "--name-prefix",
                "sales_",
            ]);
            assert!(cli.is_ok(), "{cmd}: {:?}", cli.err());
        }

        let empty = crate::Cli::try_parse_from([
            "cube",
            "dbt",
            "sync",
            "1",
            "--manifest",
            "-",
            "--output-path",
            "",
        ])
        .err()
        .expect("an empty output path should be rejected");
        assert!(empty.to_string().contains("an empty value"));
    }

    #[test]
    fn a_file_without_the_prefix_means_the_server_ignored_name_prefix() {
        let sales = Some("sales_".to_string());
        assert!(
            ensure_name_prefix_was_applied(&sales, &["model/cubes/dbt/sales_orders.yml"]).is_ok()
        );
        assert!(
            ensure_name_prefix_was_applied(&sales, &["model/cubes/dbt/dbt_orders.yml"]).is_err()
        );

        let nested = Some("sales/".to_string());
        assert!(
            ensure_name_prefix_was_applied(&nested, &["model/cubes/dbt/sales/orders.yml"]).is_ok()
        );
        assert!(ensure_name_prefix_was_applied(&nested, &["model/cubes/dbt/orders.yml"]).is_err());

        for unverifiable in [None, Some(String::new())]
            .into_iter()
            .chain(["../", "sales//", "./x_", "/x_"].map(|p| Some(p.to_string())))
        {
            assert!(ensure_name_prefix_was_applied(&unverifiable, &["x/dbt_orders.yml"]).is_ok());
        }
    }

    #[test]
    fn a_file_outside_the_requested_folder_means_the_server_ignored_output_path() {
        let requested = Some("./model/cubes/dbt/sales/".to_string());

        assert!(ensure_output_path_was_applied(
            &requested,
            [
                "model/cubes/dbt/sales/sales_orders.yml",
                "/model/cubes/dbt/sales/sub/x.yml"
            ]
        )
        .is_ok());
        assert!(
            ensure_output_path_was_applied(&requested, ["model/cubes/dbt/dbt_orders.yml"]).is_err()
        );
        // The saved folder's own name prefix must not pass for the requested folder.
        assert!(
            ensure_output_path_was_applied(&requested, ["model/cubes/dbt/sales_orders.yml"])
                .is_err()
        );
        assert!(ensure_output_path_was_applied(&None, ["anywhere.yml"]).is_ok());
        let climbing = Some("model/x/../cubes/sales".to_string());
        assert!(
            ensure_output_path_was_applied(&climbing, ["model/cubes/sales/sales_orders.yml"])
                .is_ok()
        );
        for root in ["/", ".", "./"] {
            let root = Some(root.to_string());
            assert!(ensure_output_path_was_applied(&root, ["sales_orders.yml"]).is_ok());
        }
    }

    #[test]
    fn a_committed_branch_means_the_server_ignored_the_output_flag() {
        // Blank is what a run that committed nothing reports.
        assert!(ensure_nothing_was_committed(&json!({"branchName": ""})).is_ok());
        assert!(ensure_nothing_was_committed(&json!({"syncJobId": "x"})).is_ok());

        // A name means an older server did a normal sync: a branch exists in the
        // customer's repository and the review mail has gone out, so this has to be
        // loud rather than a warning.
        let err = ensure_nothing_was_committed(&json!({"branchName": "dbt-sync/abc"}))
            .unwrap_err()
            .to_string();
        assert!(err.contains("does not support"), "{err}");
        assert!(err.contains("dbt-sync/abc"), "{err}");
    }

    #[test]
    fn the_generate_json_document_carries_the_file_list() {
        // The machine path must not print strictly less than the human one: a CI
        // step parses this to `git add` exactly what was generated.
        let files = vec![("model/cubes/dbt/orders.yml".to_string(), "x".to_string())];
        let doc = generate_json(&json!({"syncJobId": "job-1"}), ".", &files, "written", &[]);

        assert_eq!(doc["syncJobId"], json!("job-1"));
        assert_eq!(doc["outcome"], json!("written"));
        assert_eq!(doc["fileCount"], json!(1));
        assert_eq!(doc["files"], json!(["model/cubes/dbt/orders.yml"]));
        assert_eq!(doc["outputDir"], json!("."));

        // `differing` is keyed like `files` and carries a status to branch on, not an
        // English sentence to string-match.
        let drifted = generate_json(
            &json!({"syncJobId": "job-1"}),
            ".",
            &files,
            "differing",
            &[("model/cubes/dbt/orders.yml".to_string(), "differs")],
        );
        assert_eq!(
            drifted["differing"],
            json!([{"path": "model/cubes/dbt/orders.yml", "status": "differs"}])
        );
    }

    #[test]
    fn a_manifest_must_be_a_json_object() {
        let manifest = parse_manifest(r#"{"metadata":{},"nodes":{}}"#, "manifest.json")
            .expect("an object is a valid request value");
        assert!(manifest.is_object());

        let array = parse_manifest("[]", "manifest.json").unwrap_err();
        assert_eq!(
            array.to_string(),
            "dbt manifest from manifest.json must be a JSON object"
        );

        let malformed = parse_manifest("{", "manifest.json").unwrap_err();
        assert!(
            malformed
                .to_string()
                .starts_with("dbt manifest from manifest.json is not valid JSON"),
            "{malformed:#}"
        );
    }

    #[test]
    fn a_duration_is_the_servers_own_figure_or_nothing() {
        // The trap this column exists to avoid: both stamps present, no `durationMs`.
        // They are written by different processes, so their difference can disagree with
        // the server's figure and — for a run that fails moments after starting — be
        // negative. An empty cell is the honest answer; a computed one would be a
        // plausible wrong number.
        let stamps_only = json!({
            "syncJobId": "abc",
            "startedAt": "2026-08-24T10:00:00Z",
            "completedAt": "2026-08-24T10:05:00Z"
        });
        assert_eq!(cell(&history_row(&stamps_only), "DURATION"), "");
    }

    #[test]
    fn a_duration_reads_as_time() {
        // A sync runs for minutes, so the unit has to survive being read off a table.
        assert_eq!(human_duration_ms("999"), "999ms");
        assert_eq!(human_duration_ms("1000"), "1s");
        assert_eq!(human_duration_ms("59999"), "59s");
        assert_eq!(human_duration_ms("60000"), "1m 0s");
        assert_eq!(human_duration_ms("912345"), "15m 12s");
        assert_eq!(human_duration_ms("3600000"), "1h 0m");
        assert_eq!(human_duration_ms("5430000"), "1h 30m");
        // Serialised as a float, which is still a duration.
        assert_eq!(human_duration_ms("912345.0"), "15m 12s");
        // Not a count of milliseconds: shown as it arrived rather than as a confident
        // `0s`, which would report a run that took a quarter of an hour as instant.
        assert_eq!(human_duration_ms(""), "");
        assert_eq!(human_duration_ms("  "), "");
        assert_eq!(human_duration_ms("-1"), "-1");
        assert_eq!(human_duration_ms("PT15M"), "PT15M");
        // An `as` cast saturates, so this has to be rejected before it becomes a
        // confident five-billion-hour duration.
        assert_eq!(human_duration_ms("1e30"), "1e30");
        assert_eq!(human_duration_ms("inf"), "inf");
    }

    #[test]
    fn a_failure_names_the_reason_and_where_the_phase_is() {
        let message = failure(
            42,
            "sync-1",
            &json!({"error": "Compilation Error in model fct_orders\n  depends on 'stg_orders'"}),
        )
        .to_string();
        // One line, because `main` renders the chain with `{err:#}`.
        assert_eq!(
            message,
            "dbt sync sync-1 failed: Compilation Error in model fct_orders depends on \
             'stg_orders'. See which phase failed with `cube dbt logs 42 'sync-1'`"
        );
        // A reason of blanks fills the slot without answering it, so it is not a reason —
        // and this is the case where the second sentence is the only answer there is.
        for status in [json!({}), json!({"error": "   "})] {
            let message = failure(42, "sync-1", &status).to_string();
            assert!(message.contains("(no reason reported)"), "{message}");
            assert!(message.contains("cube dbt logs 42 'sync-1'"), "{message}");
        }
        // Quoted, like every other suggested command here: an id is opaque in practice,
        // but these are copied out of CI logs without being reread.
        assert!(failure(42, "a;rm -rf b", &json!({}))
            .to_string()
            .contains("`cube dbt logs 42 'a;rm -rf b'`"));
    }

    #[test]
    fn a_log_entry_says_only_what_it_carried() {
        let entry = log_entry(&json!({
            "timestamp": "2026-08-24T10:00:01Z",
            "phase": "dbt-compile",
            "level": "info",
            "stream": "system",
            "message": "Parsing dbt project\n"
        }));
        assert_eq!(entry.time, "2026-08-24T10:00:01Z");
        assert_eq!(entry.phase, "dbt-compile");
        // A line that measures no phase carries no timing, rather than a `0ms` it would
        // read as having measured one.
        assert_eq!(entry.duration, "");
        // Trailing whitespace only: this is the failure text itself, printed once, and a
        // dbt compile error means its line breaks — unlike a poll label, which repeats.
        assert_eq!(entry.message, "Parsing dbt project");
        assert!(!entry.error);
        // A null phase — the endpoint's shape for a line that belongs to none — stays
        // blank, so the line cannot render as empty brackets.
        assert!(log_entry(&json!({"phase": null})).phase.is_empty());
        assert!(log_entry(&json!({"phase": "  "})).phase.is_empty());
        // Failure levels colour the line; anything else is left plain rather than
        // announcing a failure the server never reported.
        for level in ["error", "ERROR", " Fatal ", "critical"] {
            assert!(log_entry(&json!({"level": level})).error, "{level}");
        }
        for level in ["warn", "WARNING", "info", "", "  "] {
            assert!(!log_entry(&json!({"level": level})).error, "{level}");
        }
    }

    #[test]
    fn a_log_line_carries_the_phase_and_its_timing() {
        let line = log_line(&json!({
            "timestamp": "2026-08-24T10:00:01Z",
            "level": "info",
            "phase": "dbt-compile",
            "stream": "system",
            "message": "dbt compile finished",
            "durationMs": 1_200
        }));
        assert!(line.contains("2026-08-24T10:00:01Z"), "{line}");
        // One bracket for both, so a multi-line failure below is interrupted by neither.
        assert!(line.contains("[dbt-compile 1s]"), "{line}");
        // Uncoloured, so the text arrives verbatim rather than wrapped.
        assert!(line.ends_with("dbt compile finished"), "{line}");
        // Either half alone still reads, and neither absent leaves a hole.
        assert!(log_line(&json!({"phase": "dbt-deps", "message": "x"})).contains("[dbt-deps]"));
        assert!(log_line(&json!({"durationMs": 340, "message": "x"})).contains("[340ms]"));
        let bare = log_line(&json!({"phase": " ", "durationMs": null, "message": "x"}));
        assert!(!bare.contains('['), "no empty brackets: {bare}");
        assert!(bare.ends_with('x'), "{bare}");
    }

    #[test]
    fn an_entry_whose_text_this_build_cannot_find_is_shown_as_it_arrived() {
        // Exactly the entry, once: the JSON already carries whatever a prefix would
        // repeat, so it is printed alone rather than after a timestamp and a phase.
        let unknown = json!({"ts": "2026-08-24T10:00:01Z", "detail": "a newer shape"});
        assert_eq!(log_line(&unknown), unknown.to_string());
        // A failure keeps its colour even here — the entry this build understood least is
        // the last place to drop the signal that it is one.
        let failed = json!({"level": "error", "detail": "no message field"});
        let line = log_line(&failed);
        assert!(line.contains(&failed.to_string()), "{line}");
        assert_ne!(line, failed.to_string(), "still coloured: {line}");
    }

    #[test]
    fn server_text_cannot_drive_the_terminal() {
        // dbt output and warehouse errors are text this CLI did not write, and an ESC
        // sequence in one can retitle a window, move the cursor, or overwrite the lines
        // above it in a CI log. The line breaks a compile error means are kept; the rest
        // of the control characters are not.
        let entry = log_entry(&json!({
            "phase": "dbt-compile\u{1b}[2J",
            "message": "Compilation Error\n\u{1b}]0;retitled\u{7}  in model fct_orders\tx"
        }));
        assert_eq!(entry.phase, "dbt-compile[2J");
        assert_eq!(
            entry.message,
            "Compilation Error\n]0;retitled  in model fct_orders\tx"
        );
        // The same for a cell, which is one line as well: a newline in a value would
        // otherwise break the row it sits in, and an unbounded one the whole layout.
        let row = history_row(&json!({
            "branchName": "dbt-sync/a\u{1b}[2J\nb",
            "trigger": "T".repeat(500)
        }));
        assert_eq!(cell(&row, "BRANCH"), "dbt-sync/a[2J b");
        let trigger = cell(&row, "TRIGGER");
        assert!(trigger.ends_with('…'), "bounded: {trigger}");
        assert_eq!(trigger.chars().count(), util::CELL_LIMIT + 1);
    }

    #[test]
    fn only_nonempty_objects_are_results() {
        assert!(available_result(None).is_none());
        assert!(available_result(Some(Value::Null)).is_none());
        assert!(available_result(Some(json!({}))).is_none());
        assert!(available_result(Some(json!([]))).is_none());
        assert_eq!(
            available_result(Some(json!({"generatedFiles": []}))),
            Some(json!({"generatedFiles": []}))
        );
    }

    #[test]
    fn a_blank_stage_does_not_become_empty_brackets() {
        // Also `poll`'s dedupe key: blanks that vary in width would read as movement and
        // print a line per poll, which is the thing `poll` exists to avoid.
        assert_eq!(
            status_label(&json!({"status": "BUILDING", "progress": {"stage": "  "}})),
            "BUILDING"
        );
        assert_eq!(
            status_label(&json!({"status": "BUILDING", "progress": {"message": " "}})),
            "BUILDING"
        );
        assert_eq!(
            status_label(&json!({"status": "BUILDING", "progress": {"stage": "compile"}})),
            "BUILDING (compile)"
        );
        // Padded but equal: naming the stage again would say the payload reported two
        // things when it reported one — and a stage alternating between the two
        // spellings would flip the rendering and read as movement to `poll`.
        assert_eq!(
            status_label(&json!({"status": "BUILDING", "progress": {"stage": "BUILDING "}})),
            "BUILDING"
        );
        // Padding anywhere makes a second key for one state, and `poll` reports a CHANGED
        // key — so the label a padded payload produces has to equal the one its clean
        // spelling produces, or a fifteen-minute sync prints a line per poll.
        let padded = json!({
            "status": "BUILDING ",
            "progress": {"stage": " compile", "percentComplete": " 42 ", "message": "x "}
        });
        let clean = json!({
            "status": "BUILDING",
            "progress": {"stage": "compile", "percentComplete": "42", "message": "x"}
        });
        assert_eq!(status_label(&padded), status_label(&clean));
        assert_eq!(status_label(&padded), "BUILDING (compile) 42% — x");
        // Interior newlines are the half `trim` can't reach, and the label promises one
        // line — to stderr on every change, and inside `poll`'s "(last seen: …)".
        assert_eq!(
            status_label(&json!({
                "status": "BUILDING",
                "progress": {"message": "Parsing dbt project\n  models/fct_orders.sql"}
            })),
            "BUILDING — Parsing dbt project models/fct_orders.sql"
        );
        // And length: an unbounded message would be reproduced in full on every change.
        let long = status_label(&json!({
            "status": "BUILDING",
            "progress": {"message": "x".repeat(500)}
        }));
        assert!(long.ends_with('…'), "a long message is capped: {long}");
    }

    #[test]
    fn the_document_reports_the_state_the_cli_decided_on() {
        // A gate copying the CLI's own check must not fail on a value the CLI just
        // accepted as terminal — unlike `branchName`, which stays raw because a gate
        // acts on it rather than only comparing it.
        let doc = wait_json(
            &json!({}),
            &json!({"status": " COMPLETED\n", "branchName": "  x  "}),
            "  x  ",
            None,
        );
        assert_eq!(doc["status"], json!("COMPLETED"));
        assert_eq!(doc["branchName"], json!("  x  "));
    }

    #[test]
    fn status_label_reads_like_progress() {
        let status = json!({
            "status": "COMPILING_DBT",
            "progress": { "stage": "COMPILING_DBT", "percentComplete": 50, "message": "Parsing dbt project" }
        });
        // Stage repeated in `status` is not printed twice.
        assert_eq!(
            status_label(&status),
            "COMPILING_DBT 50% — Parsing dbt project"
        );
    }

    #[test]
    fn status_label_keeps_a_stage_that_differs_from_the_status() {
        let status = json!({
            "status": "FINALIZING",
            "progress": { "stage": "COMPLETED", "percentComplete": 100 }
        });
        assert_eq!(status_label(&status), "FINALIZING (COMPLETED) 100%");
    }

    #[test]
    fn status_label_survives_a_payload_with_no_progress() {
        assert_eq!(
            status_label(&json!({ "status": "INITIALIZING" })),
            "INITIALIZING"
        );
    }

    fn cube_importing(ids: &[&str]) -> String {
        let measures: String = ids
            .iter()
            .map(|id| {
                format!(
                    "      - name: m\n        meta:\n          dbt:\n            metric_unique_id: {id}\n"
                )
            })
            .collect();
        format!("cubes:\n  - name: orders\n    measures:\n{measures}")
    }

    fn defined(ids: &[&str]) -> HashSet<String> {
        ids.iter().map(|id| id.to_string()).collect()
    }

    #[test]
    fn a_skipped_metric_the_files_on_disk_import_is_dropped() {
        let on_disk = vec![cube_importing(&[
            "metric.shop.revenue",
            "metric.shop.orders",
        ])];
        let generated = vec![(
            "model/cubes/dbt/orders.yml".to_string(),
            cube_importing(&["metric.shop.orders"]),
        )];
        let manifest = defined(&["metric.shop.revenue", "metric.shop.orders"]);

        assert_eq!(
            dropped_metric_ids(&on_disk, &generated, &manifest),
            BTreeSet::from(["metric.shop.revenue".to_string()])
        );
    }

    #[test]
    fn a_metric_removed_from_dbt_or_moved_to_another_file_is_not_dropped() {
        let on_disk = vec![cube_importing(&["metric.shop.gone", "metric.shop.moved"])];
        let generated = vec![
            (
                "model/cubes/dbt/orders.yml".to_string(),
                cube_importing(&[]),
            ),
            (
                "model/cubes/dbt/customers.yml".to_string(),
                cube_importing(&["metric.shop.moved"]),
            ),
        ];

        assert!(
            dropped_metric_ids(&on_disk, &generated, &defined(&["metric.shop.moved"])).is_empty()
        );
    }

    #[test]
    fn a_metric_id_counts_however_the_file_spells_it() {
        let content = "metric_unique_id: \"metric.a.b\"\n\
                       metric_unique_id: metric.a.c  # finance\n\
                       dbt: {\"metric_unique_id\": metric.a.d}\n\
                       sql: '{CUBE}.custom_metric.amount'\n";
        let ids: Vec<&str> = imported_metric_ids(content).collect();
        assert_eq!(ids, ["metric.a.b", "metric.a.c", "metric.a.d"]);
    }

    #[test]
    fn a_metric_the_whole_skipped_list_lacks_is_not_kept_by_this_guard() {
        let dropped = BTreeSet::from(["metric.shop.other".to_string()]);
        let skipped = json!({ "manifestStats": {
            "unsupportedMetrics": 1,
            "skippedMetrics": [{ "uniqueId": "metric.shop.revenue", "reason": "filters" }],
        }});
        assert!(ensure_imported_metrics_kept(&dropped, &skipped).is_ok());

        // A truncated list cannot rule a metric out, so it stops without a reason.
        let truncated = json!({ "manifestStats": {
            "unsupportedMetrics": 30,
            "skippedMetrics": [{ "uniqueId": "metric.shop.revenue", "reason": "filters" }],
        }});
        let message = ensure_imported_metrics_kept(&dropped, &truncated)
            .unwrap_err()
            .to_string();
        assert!(message.contains("  - metric.shop.other\n"), "{message}");
    }

    #[test]
    fn a_run_that_skipped_metrics_stops_and_names_them() {
        let dropped = BTreeSet::from(["metric.shop.revenue".to_string()]);
        let result = json!({ "manifestStats": {
            "unsupportedMetrics": 1,
            "skippedMetrics": [{ "name": "revenue", "uniqueId": "metric.shop.revenue", "reason": "filters are not supported" }],
        }});

        let message = ensure_imported_metrics_kept(&dropped, &result)
            .unwrap_err()
            .to_string();
        assert!(
            message.contains("  - metric.shop.revenue: filters are not supported"),
            "{message}"
        );
    }

    #[test]
    fn a_run_with_metric_import_off_drops_the_measures_as_asked() {
        let dropped = BTreeSet::from(["metric.shop.revenue".to_string()]);

        assert!(ensure_imported_metrics_kept(&dropped, &json!({ "manifestStats": {} })).is_ok());
        assert!(ensure_imported_metrics_kept(
            &BTreeSet::new(),
            &json!({ "manifestStats": { "unsupportedMetrics": 2 } })
        )
        .is_ok());
    }

    #[test]
    fn the_files_on_disk_are_read_and_a_missing_one_is_skipped() {
        let root =
            std::env::temp_dir().join(format!("cube-cli-dbt-existing-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&root);
        std::fs::create_dir_all(root.join("model/cubes/dbt")).unwrap();
        std::fs::write(root.join("model/cubes/dbt/orders.yml"), b"on disk \xff").unwrap();
        let files = vec![
            ("model/cubes/dbt/orders.yml".to_string(), "new".to_string()),
            (
                "model/cubes/dbt/customers.yml".to_string(),
                "new".to_string(),
            ),
        ];

        assert_eq!(read_existing(&root, &files).unwrap(), ["on disk \u{fffd}"]);
        let _ = std::fs::remove_dir_all(&root);
    }
}
