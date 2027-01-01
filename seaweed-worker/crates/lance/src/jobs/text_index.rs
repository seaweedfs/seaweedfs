use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use anyhow::{Result, anyhow, bail};
use arrow_array::{Array, ListArray, StringArray};
use async_trait::async_trait;
use futures::TryStreamExt;
use seaweed_worker_core::config_form::{form, int_or, int_value, number_field, string_value};
use seaweed_worker_core::pb::{
    AdminRuntimeDefaults, ConfigValue, DetectionComplete, DetectionProposals, ExecuteJobRequest,
    JobCompleted, JobProgressUpdate, JobProposal, JobResult, JobTypeCapability, JobTypeDescriptor,
    RunDetectionRequest,
};
use seaweed_worker_core::{DetectionSender, ExecutionSender, JobHandler};
use tracing::warn;

use crate::admin_cluster::{AdminCluster, filer_group};
use crate::catalog::parse_id;
use crate::dataset;
use crate::jobs::metadata_index::{Action, has_nulls, run_in, string_param};
use crate::jobs::vector_index::{
    EXECUTION_TIMEOUT_SECONDS, declare_build_runtime, is_vector_table,
};
use crate::jobs::{clamp, string_list, table_id};
use crate::metadata_index::{self, DEFAULT_SEGMENT_ROWS, RACE_GRACE, State};
use crate::text_index::TEXT_FIELDS;

pub const JOB_TYPE: &str = "lance_text_index";

const SEGMENT_ROWS_FLOOR: i64 = 1_000;
const SEGMENT_ROWS_CEILING: i64 = 1_000_000_000;
pub const DEFAULT_MIN_UNINDEXED_ROWS: u64 = 10_000;
pub const DEFAULT_MIN_UNINDEXED_BYTES: u64 = 64 << 20;
pub const DEFAULT_MAX_UNINDEXED_AGE: Duration = Duration::from_secs(600);

/// When the rows no segment of a ready field covers get a segment of their
/// own: once there are `rows` of them, their text reaches `bytes`, or the
/// oldest has waited `age`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Thresholds {
    pub rows: u64,
    pub bytes: u64,
    pub age: Duration,
}

impl Default for Thresholds {
    fn default() -> Self {
        Self {
            rows: DEFAULT_MIN_UNINDEXED_ROWS,
            bytes: DEFAULT_MIN_UNINDEXED_BYTES,
            age: DEFAULT_MAX_UNINDEXED_AGE,
        }
    }
}

/// The work a table asks for of its text-search fields, with a note on each:
/// requested and `building` fields to add, `off` ones to remove, and `ready`
/// ones whose uncovered rows reach a [`Thresholds`] bound. `waited` reports
/// how long a column has had uncovered rows, told its segment count while it
/// has any: a new segment restarts the wait.
pub async fn pending(
    dataset: &lance::Dataset,
    thresholds: &Thresholds,
    waited: &(dyn Fn(&str, Option<usize>) -> Duration + Sync),
) -> Result<Vec<(String, Action, String)>> {
    let mut out: Vec<(String, Action, String)> = metadata_index::requests_in(&TEXT_FIELDS, dataset)
        .into_iter()
        .map(|(key, _)| (key, Action::Add, String::new()))
        .collect();
    for key in metadata_index::keys_in(&TEXT_FIELDS, dataset) {
        let action = match key.state {
            Some(State::Building) => Action::Add,
            Some(State::Off) => Action::Remove,
            Some(State::Ready) => {
                let segments = metadata_index::segments(dataset, &key.column).await?;
                let uncovered = metadata_index::unindexed(dataset, &segments);
                let rows: u64 = uncovered.iter().map(|(_, rows)| rows).sum();
                // A field removed and added again under the column name gets
                // a new field id, so its wait starts over.
                let field = dataset.schema().field(&key.column).map_or(-1, |f| f.id);
                let waited = waited(
                    &format!("{}#{field}", key.column),
                    (rows > 0).then_some(segments.len()),
                );
                if rows == 0 {
                    continue;
                }
                let mut note =
                    format!("{rows} uncovered rows, oldest waited {}s", waited.as_secs());
                let due = segments.is_empty()
                    || rows >= thresholds.rows
                    || waited >= thresholds.age
                    || has_nulls(dataset, &key.column, &uncovered).await?
                    || (thresholds.bytes < u64::MAX && {
                        let bytes =
                            text_bytes(dataset, &key.column, &uncovered, thresholds.bytes).await?;
                        note.push_str(&format!(", {bytes} text bytes"));
                        bytes >= thresholds.bytes
                    });
                if !due {
                    continue;
                }
                out.push((key.key, Action::Maintain, note));
                continue;
            }
            None => continue,
        };
        out.push((key.key, action, String::new()));
    }
    Ok(out)
}

/// The bytes of text `column` holds in `fragments`, read only until they
/// reach `limit`.
async fn text_bytes(
    dataset: &lance::Dataset,
    column: &str,
    fragments: &[(u32, u64)],
    limit: u64,
) -> Result<u64> {
    let ids: Vec<u64> = fragments.iter().map(|(id, _)| *id as u64).collect();
    let mut scanner = dataset.scan();
    scanner.project(&[column])?.with_fragments(
        dataset
            .fragments()
            .iter()
            .filter(|f| ids.contains(&f.id))
            .cloned()
            .collect(),
    );
    let mut stream = scanner.try_into_stream().await?;
    let mut bytes = 0u64;
    while let Some(batch) = stream.try_next().await? {
        let Some(lists) = batch.column(0).as_any().downcast_ref::<ListArray>() else {
            bail!("{column} is not a list of strings");
        };
        if let Some(values) = lists.values().as_any().downcast_ref::<StringArray>() {
            bytes += values.value_data().len() as u64;
        }
        if bytes >= limit {
            break;
        }
    }
    Ok(bytes)
}

/// Carries out `action` on text-search field `key`, as the table now
/// records it. A maintenance pass indexes whatever is uncovered: detection
/// already judged it due.
pub async fn run(
    dataset: &mut lance::Dataset,
    key: &str,
    action: Action,
    segment_rows: u64,
    grace: Duration,
) -> Result<String> {
    run_in(&TEXT_FIELDS, dataset, key, action, segment_rows, 0, grace).await
}

/// Adds, maintains and removes the text-search fields of S3 Vectors
/// indexes, as each index's table records them.
pub struct TextIndexHandler {
    cluster: Arc<AdminCluster>,
    metrics: Option<crate::metrics::LanceMetrics>,
    /// By filer group, when each table column was first seen with uncovered
    /// rows, and its segment count then.
    waiting: Mutex<HashMap<String, HashMap<String, (usize, Instant)>>>,
    /// By filer group, the table and field a capped detection pass stopped at, where the
    /// next starts, so work proposed on every pass cannot keep the rest out.
    resume: Mutex<HashMap<String, (String, String)>>,
}

impl TextIndexHandler {
    pub fn new(cluster: Arc<AdminCluster>) -> Self {
        Self {
            cluster,
            metrics: None,
            waiting: Mutex::default(),
            resume: Mutex::default(),
        }
    }

    pub fn with_metrics(mut self, metrics: Option<crate::metrics::LanceMetrics>) -> Self {
        self.metrics = metrics;
        self
    }

    fn waited(&self, group: &str, table: &str, column: &str, segments: Option<usize>) -> Duration {
        let Ok(mut waiting) = self.waiting.lock() else {
            return Duration::ZERO;
        };
        let waiting = waiting.entry(group.to_string()).or_default();
        let key = format!("{table}/{column}");
        let Some(segments) = segments else {
            waiting.remove(&key);
            return Duration::ZERO;
        };
        let since = waiting
            .entry(key)
            .or_insert_with(|| (segments, Instant::now()));
        if since.0 != segments {
            *since = (segments, Instant::now());
        }
        since.1.elapsed()
    }

    /// Forgets the waits of columns a full pass did not see, keeping those
    /// of the tables in `unread` (each `table/`), which it could not read.
    fn forget_unseen(
        &self,
        group: &str,
        seen: &std::collections::HashSet<String>,
        unread: &[String],
    ) {
        if let Ok(mut waiting) = self.waiting.lock() {
            waiting
                .entry(group.to_string())
                .or_default()
                .retain(|key, _| {
                    seen.contains(key) || unread.iter().any(|table| key.starts_with(table))
                });
        }
    }
}

fn settings(values: &HashMap<String, ConfigValue>) -> (u64, Thresholds) {
    let defaults = Thresholds::default();
    (
        clamp(
            int_or(values, "segment_rows", DEFAULT_SEGMENT_ROWS as i64),
            SEGMENT_ROWS_FLOOR,
            SEGMENT_ROWS_CEILING,
        ) as u64,
        Thresholds {
            rows: clamp(
                int_or(values, "min_unindexed_rows", defaults.rows as i64),
                1,
                100_000_000,
            ) as u64,
            bytes: clamp(
                int_or(values, "min_unindexed_bytes", defaults.bytes as i64),
                1,
                1 << 40,
            ) as u64,
            age: Duration::from_secs(clamp(
                int_or(
                    values,
                    "max_unindexed_age_seconds",
                    defaults.age.as_secs() as i64,
                ),
                0,
                7 * 24 * 3600,
            ) as u64),
        },
    )
}

#[async_trait]
impl JobHandler for TextIndexHandler {
    fn capability(&self) -> JobTypeCapability {
        JobTypeCapability {
            job_type: JOB_TYPE.to_string(),
            can_detect: true,
            can_execute: true,
            max_detection_concurrency: 1,
            max_execution_concurrency: 1,
            display_name: "Lance Text Index".to_string(),
            description: "Add, maintain and remove the text-search fields of S3 Vectors indexes"
                .to_string(),
            weight: 40,
        }
    }

    fn descriptor(&self) -> JobTypeDescriptor {
        let defaults_of = Thresholds::default();
        let mut defaults: HashMap<String, ConfigValue> = HashMap::new();
        defaults.insert(
            "segment_rows".to_string(),
            int_value(DEFAULT_SEGMENT_ROWS as i64),
        );
        defaults.insert(
            "min_unindexed_rows".to_string(),
            int_value(defaults_of.rows as i64),
        );
        defaults.insert(
            "min_unindexed_bytes".to_string(),
            int_value(defaults_of.bytes as i64),
        );
        defaults.insert(
            "max_unindexed_age_seconds".to_string(),
            int_value(defaults_of.age.as_secs() as i64),
        );
        JobTypeDescriptor {
            job_type: JOB_TYPE.to_string(),
            display_name: "Lance Text Index".to_string(),
            description:
                "Keep an inverted index for each text-search field an S3 Vectors index asks for"
                    .to_string(),
            icon: "fas fa-font".to_string(),
            descriptor_version: 1,
            worker_config_form: Some(form(
                "lance-text-index-worker",
                "Text index",
                vec![
                    number_field(
                        "segment_rows",
                        "Segment rows",
                        "Rows an index segment covers at most",
                        SEGMENT_ROWS_FLOOR,
                        SEGMENT_ROWS_CEILING,
                    ),
                    number_field(
                        "min_unindexed_rows",
                        "Uncovered rows",
                        "Rows no segment covers that start a new segment",
                        1,
                        100_000_000,
                    ),
                    number_field(
                        "min_unindexed_bytes",
                        "Uncovered text bytes",
                        "Bytes of uncovered text that start a new segment",
                        1,
                        1 << 40,
                    ),
                    number_field(
                        "max_unindexed_age_seconds",
                        "Uncovered age",
                        "Seconds uncovered rows wait before a new segment starts anyway",
                        0,
                        7 * 24 * 3600,
                    ),
                ],
                defaults.clone(),
            )),
            worker_default_values: defaults,
            admin_runtime_defaults: Some(AdminRuntimeDefaults {
                job_type_max_runtime_seconds: EXECUTION_TIMEOUT_SECONDS,
                execution_timeout_seconds: EXECUTION_TIMEOUT_SECONDS,
                ..Default::default()
            }),
            ..Default::default()
        }
    }

    async fn detect(
        &self,
        request: &RunDetectionRequest,
        sender: &dyn DetectionSender,
    ) -> Result<()> {
        let (_, thresholds) = settings(&request.worker_config_values);
        let max_results = usize::try_from(request.max_results).unwrap_or(0);
        let cluster = self.cluster.of(request.cluster_context.as_ref());
        let client = cluster.client()?;
        let storage = cluster.storage()?;
        let mut pass = Pass {
            max: max_results,
            ..Default::default()
        };
        let seen = Mutex::new(std::collections::HashSet::new());
        let mut unread = Vec::new();
        let tables = client.list_all_tables().await?;
        let group = filer_group(request.cluster_context.as_ref());
        let resume = self
            .resume
            .lock()
            .ok()
            .and_then(|resume| resume.get(&group).cloned());
        let resume_table = resume.as_ref().map(|(table, _)| table.as_str());
        'tables: for encoded in scan_order(&tables, resume_table) {
            let id = parse_id(encoded);
            if !is_vector_table(&id) {
                continue;
            }
            let mut table = match dataset::open(&client, &id, &storage).await {
                Ok(table) => table,
                Err(err) => {
                    if let Some(counters) = &self.metrics {
                        counters.worker.object_skipped(JOB_TYPE, "open");
                    }
                    warn!("skipping {encoded}: {err:#}");
                    unread.push(format!("{encoded}/"));
                    continue;
                }
            };
            if let Some(counters) = &self.metrics {
                counters.worker.object_seen(JOB_TYPE);
            }
            let waited = |column: &str, segments: Option<usize>| {
                if let Ok(mut seen) = seen.lock() {
                    seen.insert(format!("{encoded}/{column}"));
                }
                self.waited(&group, encoded, column, segments)
            };
            // A sort that stopped after its overwrite left its text-search
            // fields to request again.
            if let Err(err) = super::sort::recover_text_fields(&mut table.dataset).await {
                warn!("{encoded}: requesting again the fields a sort dropped failed: {err:#}");
            }
            let work = match pending(&table.dataset, &thresholds, &waited).await {
                Ok(work) => work,
                Err(err) => {
                    warn!("skipping {encoded}: reading its text-search fields failed: {err:#}");
                    unread.push(format!("{encoded}/"));
                    continue;
                }
            };
            let from = resume
                .as_ref()
                .filter(|(table, _)| table == encoded)
                .map(|(_, key)| key.as_str());
            if !pass.offer(&id, encoded, work, from) {
                break 'tables;
            }
        }
        pass.finish();
        let Pass {
            proposals, stopped, ..
        } = pass;
        let has_more = stopped.is_some();
        if let Ok(mut resume) = self.resume.lock() {
            match stopped {
                Some(stopped) => resume.insert(group.clone(), stopped),
                None => resume.remove(&group),
            };
        }
        // A pass that saw every table forgets the columns it did not see:
        // tables and fields removed since.
        if !has_more && let Ok(seen) = seen.lock() {
            self.forget_unseen(&group, &seen, &unread);
        }
        let total = proposals.len() as i32;
        sender.send_proposals(DetectionProposals {
            request_id: request.request_id.clone(),
            job_type: JOB_TYPE.to_string(),
            proposals,
            has_more,
        })?;
        sender.send_complete(DetectionComplete {
            request_id: request.request_id.clone(),
            job_type: JOB_TYPE.to_string(),
            success: true,
            error_message: String::new(),
            total_proposals: total,
            skipped_reason: String::new(),
            eligible_after: None,
        })?;
        Ok(())
    }

    async fn execute(
        &self,
        request: &ExecuteJobRequest,
        sender: &dyn ExecutionSender,
    ) -> Result<()> {
        let job = request
            .job
            .as_ref()
            .ok_or_else(|| anyhow!("execute request carried no job"))?;
        let id = table_id(&job.parameters)
            .ok_or_else(|| anyhow!("job {} carried no table_id", job.job_id))?;
        if !is_vector_table(&id) {
            bail!("{} is not an S3 Vectors index", id.join("/"));
        }
        let key = string_param(&job.parameters, "key")
            .ok_or_else(|| anyhow!("job {} carried no key", job.job_id))?;
        let action = string_param(&job.parameters, "action")
            .as_deref()
            .and_then(Action::parse)
            .ok_or_else(|| anyhow!("job {} carried no valid action", job.job_id))?;
        let (segment_rows, _) = settings(&request.worker_config_values);
        sender.send_progress(JobProgressUpdate {
            request_id: request.request_id.clone(),
            job_id: job.job_id.clone(),
            job_type: JOB_TYPE.to_string(),
            progress_percent: 10.0,
            stage: format!("{} {key}", action.as_str()),
            ..Default::default()
        })?;
        let cluster = self.cluster.of(request.cluster_context.as_ref());
        let client = cluster.client()?;
        let storage = cluster.storage()?;
        let mut table = dataset::open(&client, &id, &storage).await?;
        let summary = run(&mut table.dataset, &key, action, segment_rows, RACE_GRACE).await?;
        sender.send_completed(JobCompleted {
            request_id: request.request_id.clone(),
            job_id: job.job_id.clone(),
            job_type: JOB_TYPE.to_string(),
            success: true,
            result: Some(JobResult {
                summary,
                ..Default::default()
            }),
            ..Default::default()
        })?;
        Ok(())
    }
}

type Work = Vec<(String, Action, String)>;

/// The proposals of one detection pass, at most `max` of them (0: no cap).
/// The table the last capped pass stopped at goes on from the field it
/// stopped at; its fields before that wait until every other table had its
/// turn, so fields that stay due in one table cannot hold back the others.
#[derive(Default)]
struct Pass {
    max: usize,
    proposals: Vec<JobProposal>,
    deferred: Vec<(Vec<String>, String, Work)>,
    stopped: Option<(String, String)>,
}

impl Pass {
    /// Proposes table `encoded`'s `work` from the field `from` names; false
    /// once the cap stopped the pass.
    fn offer(&mut self, id: &[String], encoded: &str, mut work: Work, from: Option<&str>) -> bool {
        if let Some(start) = from.and_then(|key| work.iter().position(|(k, _, _)| k == key)) {
            let rest = work.split_off(start);
            self.deferred.push((id.to_vec(), encoded.to_string(), work));
            work = rest;
        }
        self.propose(id, encoded, work)
    }

    /// Proposes the fields [`Pass::offer`] held back, after every table,
    /// unless the cap stopped the pass first.
    fn finish(&mut self) {
        if self.stopped.is_some() {
            return;
        }
        for (id, encoded, work) in std::mem::take(&mut self.deferred) {
            if !self.propose(&id, &encoded, work) {
                return;
            }
        }
    }

    fn propose(&mut self, id: &[String], encoded: &str, work: Work) -> bool {
        for (key, action, note) in work {
            if self.max > 0 && self.proposals.len() >= self.max {
                self.stopped = Some((encoded.to_string(), key));
                return false;
            }
            self.proposals
                .push(proposal(id, encoded, &key, action, &note));
        }
        true
    }
}

/// `tables` from `resume`, or from the first table after it, round to the
/// one before.
fn scan_order<'a>(tables: &'a [String], resume: Option<&str>) -> Vec<&'a String> {
    let start = resume
        .and_then(|r| {
            tables
                .iter()
                .position(|t| t == r)
                .or_else(|| tables.iter().position(|t| t.as_str() > r))
        })
        .unwrap_or(0);
    tables[start..].iter().chain(&tables[..start]).collect()
}

fn proposal(id: &[String], encoded: &str, key: &str, action: Action, note: &str) -> JobProposal {
    let mut parameters: HashMap<String, ConfigValue> = HashMap::new();
    parameters.insert("table_id".to_string(), string_list(id));
    parameters.insert("key".to_string(), string_value(key));
    parameters.insert("action".to_string(), string_value(action.as_str()));
    declare_build_runtime(&mut parameters);
    let dedupe = format!("{JOB_TYPE}:{encoded}:{key}:{}", action.as_str());
    let mut summary = format!("{} text-search field {key} of {encoded}", action.as_str());
    if !note.is_empty() {
        summary.push_str(&format!(" ({note})"));
    }
    JobProposal {
        proposal_id: dedupe.clone(),
        dedupe_key: dedupe,
        job_type: JOB_TYPE.to_string(),
        summary,
        parameters,
        ..Default::default()
    }
}

#[cfg(test)]
mod tests {
    /// The fields `passes` detection passes capped at `max` propose over
    /// `tables`, each a table and its due fields, as `table/field`.
    fn capped_passes(tables: &[(&str, &[&str])], max: usize, passes: usize) -> Vec<String> {
        let names: Vec<String> = tables.iter().map(|(t, _)| t.to_string()).collect();
        let mut resume: Option<(String, String)> = None;
        let mut proposed = Vec::new();
        for _ in 0..passes {
            let mut pass = super::Pass {
                max,
                ..Default::default()
            };
            for encoded in super::scan_order(&names, resume.as_ref().map(|(t, _)| t.as_str())) {
                let fields = tables.iter().find(|(t, _)| t == encoded).unwrap().1;
                let work = fields
                    .iter()
                    .map(|k| (k.to_string(), super::Action::Add, String::new()))
                    .collect();
                let from = resume
                    .as_ref()
                    .filter(|(t, _)| t == encoded)
                    .map(|(_, k)| k.as_str());
                if !pass.offer(&[encoded.clone()], encoded, work, from) {
                    break;
                }
            }
            pass.finish();
            proposed.extend(pass.proposals.iter().map(|p| {
                let parts: Vec<&str> = p.dedupe_key.split(':').collect();
                format!("{}/{}", parts[1], parts[2])
            }));
            resume = pass.stopped;
        }
        proposed
    }

    #[test]
    fn capped_passes_take_turns_among_a_tables_fields() {
        assert_eq!(
            capped_passes(&[("t", &["a", "b", "c"])], 1, 4),
            ["t/a", "t/b", "t/c", "t/a"]
        );
    }

    #[test]
    fn fields_that_stay_due_in_one_table_do_not_hold_back_the_others() {
        let tables: &[(&str, &[&str])] = &[("a", &["x", "y"]), ("b", &["z"])];
        assert_eq!(
            capped_passes(tables, 1, 6),
            ["a/x", "a/y", "b/z", "a/x", "a/y", "b/z"]
        );
        assert_eq!(
            capped_passes(tables, 2, 3),
            ["a/x", "a/y", "b/z", "a/x", "a/y", "b/z"]
        );
        assert_eq!(capped_passes(tables, 0, 1), ["a/x", "a/y", "b/z"]);
    }

    #[test]
    fn a_capped_pass_resumes_at_the_table_it_stopped_at() {
        let tables: Vec<String> = ["a", "b", "c", "d"].iter().map(|t| t.to_string()).collect();
        let order = |resume| {
            super::scan_order(&tables, resume)
                .into_iter()
                .map(String::as_str)
                .collect::<Vec<_>>()
        };
        assert_eq!(order(None), ["a", "b", "c", "d"]);
        assert_eq!(order(Some("c")), ["c", "d", "a", "b"]);
        assert_eq!(order(Some("bb")), ["c", "d", "a", "b"]);
        assert_eq!(order(Some("z")), ["a", "b", "c", "d"]);
    }

    use super::*;
    use crate::metadata_index::tests::lifecycle::{table, upsert};
    use crate::text_index;
    use lance::Dataset;
    use lance::dataset::optimize::{CompactionOptions, compact_files};
    use lance::index::DatasetIndexExt;
    use lance_index::scalar::FullTextSearchQuery;

    fn none_waited(_: &str, _: Option<usize>) -> Duration {
        Duration::ZERO
    }

    const NEVER: Thresholds = Thresholds {
        rows: u64::MAX,
        bytes: u64::MAX,
        age: Duration::MAX,
    };

    async fn search(dataset: &Dataset, column: &str, text: &str) -> Vec<String> {
        let mut scan = dataset.scan();
        scan.project(&["key"]).unwrap();
        scan.full_text_search(
            FullTextSearchQuery::new(text.to_string())
                .with_column(column.to_string())
                .unwrap(),
        )
        .unwrap();
        let mut keys = Vec::new();
        let mut stream = scan.try_into_stream().await.unwrap();
        while let Some(batch) = stream.try_next().await.unwrap() {
            let col = batch.column_by_name("key").unwrap();
            let col = col.as_any().downcast_ref::<StringArray>().unwrap();
            keys.extend(col.iter().map(|k| k.unwrap().to_string()));
        }
        keys.sort();
        keys
    }

    fn rare(range: std::ops::Range<usize>) -> Vec<String> {
        let mut keys: Vec<String> = range
            .filter(|i| i % 10 < 2)
            .map(|i| format!("k{i}"))
            .collect();
        keys.sort();
        keys
    }

    /// Asks for `author` as a text-search field and builds it.
    async fn add_author(dataset: &mut Dataset, language: &str) -> String {
        text_index::update(dataset, &[("author".into(), language.into())], &[])
            .await
            .unwrap();
        let work = pending(dataset, &Thresholds::default(), &none_waited)
            .await
            .unwrap();
        assert_eq!(work, [("author".to_string(), Action::Add, String::new())]);
        run(dataset, "author", Action::Add, 1_000_000, Duration::ZERO)
            .await
            .unwrap();
        let field = text_index::fields_of(dataset).remove(0);
        assert_eq!(
            (field.language.as_str(), field.status()),
            (language, Some(text_index::ACTIVE))
        );
        assert!(metadata_index::requests_in(&TEXT_FIELDS, dataset).is_empty());
        field.column.unwrap()
    }

    #[tokio::test]
    async fn a_requested_field_is_built_searchable_and_left_alone() {
        let dir = tempfile::tempdir().unwrap();
        let mut dataset = table(&dir, 2).await;
        let column = add_author(&mut dataset, "en").await;
        assert_eq!(
            metadata_index::segments(&dataset, &column)
                .await
                .unwrap()
                .len(),
            1
        );
        assert_eq!(search(&dataset, &column, "rare").await, rare(0..2000));
        assert_eq!(search(&dataset, &column, "RARE").await, rare(0..2000));
        assert!(
            pending(&dataset, &Thresholds::default(), &none_waited)
                .await
                .unwrap()
                .is_empty()
        );
        assert!(metadata_index::keys_of(&dataset).is_empty());
    }

    #[tokio::test]
    async fn uncovered_rows_wait_for_a_threshold_then_get_a_new_segment() {
        let dir = tempfile::tempdir().unwrap();
        let mut dataset = table(&dir, 1).await;
        let column = add_author(&mut dataset, "").await;
        let before = metadata_index::segments(&dataset, &column).await.unwrap();
        let files = index_files(&dir, before[0].uuid);
        dataset = upsert(dataset, 1000..1020).await;
        assert_eq!(search(&dataset, &column, "rare").await, rare(0..1020));

        assert!(
            pending(&dataset, &NEVER, &none_waited)
                .await
                .unwrap()
                .is_empty()
        );
        for due in [
            Thresholds { rows: 20, ..NEVER },
            Thresholds { bytes: 40, ..NEVER },
            Thresholds {
                age: Duration::from_secs(5),
                ..NEVER
            },
        ] {
            let waited = |_: &str, segments: Option<usize>| {
                assert_eq!(segments, Some(1));
                Duration::from_secs(5)
            };
            let work = pending(&dataset, &due, &waited).await.unwrap();
            assert_eq!(work.len(), 1, "{due:?}");
            assert_eq!(work[0].1, Action::Maintain);
            assert!(work[0].2.starts_with("20 uncovered rows"), "{}", work[0].2);
        }

        run(
            &mut dataset,
            "author",
            Action::Maintain,
            1_000_000,
            Duration::ZERO,
        )
        .await
        .unwrap();
        let after = metadata_index::segments(&dataset, &column).await.unwrap();
        assert_eq!(after.len(), 2);
        assert_eq!(after[0].uuid, before[0].uuid);
        assert_eq!(index_files(&dir, before[0].uuid), files);
        assert_eq!(search(&dataset, &column, "rare").await, rare(0..1020));
        let waited = |_: &str, segments: Option<usize>| {
            assert_eq!(segments, None);
            Duration::ZERO
        };
        assert!(
            pending(&dataset, &Thresholds { rows: 1, ..NEVER }, &waited)
                .await
                .unwrap()
                .is_empty()
        );
    }

    /// The files under `dir`, by path relative to it.
    fn files_under(dir: &std::path::Path) -> Vec<(String, u64)> {
        let mut out = Vec::new();
        for e in std::fs::read_dir(dir).unwrap() {
            let e = e.unwrap();
            let name = e.file_name().into_string().unwrap();
            if e.file_type().unwrap().is_dir() {
                out.extend(
                    files_under(&e.path())
                        .into_iter()
                        .map(|(p, n)| (format!("{name}/{p}"), n)),
                );
            } else {
                out.push((name, e.metadata().unwrap().len()));
            }
        }
        out.sort();
        out
    }

    #[tokio::test]
    async fn a_segment_commits_the_files_its_merge_left() {
        let dir = tempfile::tempdir().unwrap();
        let mut dataset = table(&dir, 1).await;
        let column = add_author(&mut dataset, "").await;
        let name = text_index::index_name(&column);
        for index in dataset
            .load_indices()
            .await
            .unwrap()
            .iter()
            .filter(|i| i.name == name)
        {
            let segment_dir = dir.path().join("_indices").join(index.uuid.to_string());
            let mut committed: Vec<(String, u64)> = index
                .files
                .as_ref()
                .unwrap()
                .iter()
                .map(|f| (f.path.clone(), f.size_bytes))
                .collect();
            committed.sort();
            assert_eq!(committed, files_under(&segment_dir));
        }
    }

    #[tokio::test]
    async fn small_segments_are_built_again_once_there_are_too_many() {
        let dir = tempfile::tempdir().unwrap();
        let mut dataset = table(&dir, 1).await;
        let column = add_author(&mut dataset, "").await;
        let mut end = 1000;
        for _ in 0..text_index::MAX_SMALL_SEGMENTS + 3 {
            dataset = upsert(dataset, end..end + 10).await;
            end += 10;
            run(
                &mut dataset,
                "author",
                Action::Maintain,
                1_000_000,
                Duration::ZERO,
            )
            .await
            .unwrap();
            let segments = metadata_index::segments(&dataset, &column).await.unwrap();
            assert!(
                segments.len() <= text_index::MAX_SMALL_SEGMENTS,
                "{}",
                segments.len()
            );
            assert!(metadata_index::unindexed(&dataset, &segments).is_empty());
        }
        assert_eq!(search(&dataset, &column, "rare").await, rare(0..end));
    }

    #[tokio::test]
    async fn a_build_stopped_partway_keeps_the_segments_it_committed() {
        let dir = tempfile::tempdir().unwrap();
        let mut dataset = table(&dir, 1).await;
        let column = add_author(&mut dataset, "").await;
        dataset = upsert(dataset, 1000..1010).await;
        dataset = upsert(dataset, 1010..1020).await;
        let segments = metadata_index::segments(&dataset, &column).await.unwrap();
        let pending: Vec<u32> = metadata_index::unindexed(&dataset, &segments)
            .iter()
            .map(|(id, _)| *id)
            .collect();
        assert_eq!(pending.len(), 2);
        let params = text_index::index_params("").unwrap();
        let stopped = metadata_index::build_segments(
            &mut dataset,
            &column,
            lance_index::IndexType::Inverted,
            &params,
            vec![vec![pending[0]], vec![u32::MAX]],
            &[],
        )
        .await;
        assert!(stopped.is_err());
        dataset.checkout_latest().await.unwrap();
        let segments = metadata_index::segments(&dataset, &column).await.unwrap();
        let left: Vec<u32> = metadata_index::unindexed(&dataset, &segments)
            .iter()
            .map(|(id, _)| *id)
            .collect();
        assert_eq!(left, [pending[1]]);
        run(
            &mut dataset,
            "author",
            Action::Maintain,
            1_000_000,
            Duration::ZERO,
        )
        .await
        .unwrap();
        let segments = metadata_index::segments(&dataset, &column).await.unwrap();
        assert!(metadata_index::unindexed(&dataset, &segments).is_empty());
        assert_eq!(search(&dataset, &column, "rare").await, rare(0..1020));
    }

    #[tokio::test]
    async fn small_segments_that_cannot_be_combined_are_left_alone() {
        let dir = tempfile::tempdir().unwrap();
        let mut dataset = table(&dir, 1).await;
        let column = add_author(&mut dataset, "").await;
        let mut end = 1000;
        let mut built = Vec::new();
        for _ in 0..text_index::MAX_SMALL_SEGMENTS + 2 {
            dataset = upsert(dataset, end..end + 10).await;
            end += 10;
            run(&mut dataset, "author", Action::Maintain, 15, Duration::ZERO)
                .await
                .unwrap();
            let segments = metadata_index::segments(&dataset, &column).await.unwrap();
            let uuids: Vec<_> = segments.iter().map(|s| s.uuid).collect();
            assert_eq!(uuids[..built.len()], built[..]);
            built = uuids;
        }
        assert_eq!(built.len(), text_index::MAX_SMALL_SEGMENTS + 3);
        assert_eq!(search(&dataset, &column, "rare").await, rare(0..end));
    }

    #[tokio::test]
    async fn segments_over_half_full_are_never_built_again() {
        let dir = tempfile::tempdir().unwrap();
        let mut dataset = table(&dir, 1).await;
        let column = add_author(&mut dataset, "").await;
        let mut end = 1000;
        // Rows `i % 10 == 2` lack the field: skip them.
        let mut pass = |dataset: Dataset, rows: usize| {
            if rows == 1 && end % 10 == 2 {
                end += 1;
            }
            let range = end..end + rows;
            end += rows;
            async move {
                let mut dataset = upsert(dataset, range).await;
                run(&mut dataset, "author", Action::Maintain, 15, Duration::ZERO)
                    .await
                    .unwrap();
                dataset
            }
        };
        for _ in 0..text_index::MAX_SMALL_SEGMENTS {
            dataset = pass(dataset, 10).await;
        }
        let kept: Vec<_> = metadata_index::segments(&dataset, &column)
            .await
            .unwrap()
            .iter()
            .map(|s| s.uuid)
            .collect();
        for _ in 0..3 * text_index::MAX_SMALL_SEGMENTS {
            dataset = pass(dataset, 1).await;
            let segments = metadata_index::segments(&dataset, &column).await.unwrap();
            assert_eq!(
                segments[..kept.len()]
                    .iter()
                    .map(|s| s.uuid)
                    .collect::<Vec<_>>(),
                kept
            );
            assert!(segments.len() <= kept.len() + 2 * text_index::MAX_SMALL_SEGMENTS);
        }
        assert_eq!(search(&dataset, &column, "rare").await, rare(0..end));
    }

    #[tokio::test]
    async fn rows_without_the_field_are_covered_too() {
        let dir = tempfile::tempdir().unwrap();
        let mut dataset = table(&dir, 1).await;
        let column = add_author(&mut dataset, "").await;
        dataset = upsert(dataset, 1002..1003).await;
        run(
            &mut dataset,
            "author",
            Action::Maintain,
            1_000_000,
            Duration::ZERO,
        )
        .await
        .unwrap();
        let segments = metadata_index::segments(&dataset, &column).await.unwrap();
        assert!(metadata_index::unindexed(&dataset, &segments).is_empty());
        assert_eq!(search(&dataset, &column, "rare").await, rare(0..1000));
        compact_files(&mut dataset, CompactionOptions::default(), None)
            .await
            .unwrap();
        assert_eq!(search(&dataset, &column, "rare").await, rare(0..1000));
    }

    /// The files of index segment `uuid`, with their sizes.
    fn index_files(dir: &tempfile::TempDir, uuid: uuid::Uuid) -> Vec<(String, u64)> {
        let mut files: Vec<(String, u64)> =
            std::fs::read_dir(dir.path().join("_indices").join(uuid.to_string()))
                .unwrap()
                .map(|e| {
                    let e = e.unwrap();
                    (
                        e.file_name().into_string().unwrap(),
                        e.metadata().unwrap().len(),
                    )
                })
                .collect();
        files.sort();
        assert!(!files.is_empty());
        files
    }

    #[test]
    fn a_new_segment_restarts_the_wait() {
        let handler = TextIndexHandler::new(Arc::new(AdminCluster::default()));
        let long_ago = Instant::now()
            .checked_sub(Duration::from_secs(700))
            .unwrap();
        handler
            .waiting
            .lock()
            .unwrap()
            .entry(String::new())
            .or_default()
            .insert("t/c".to_string(), (1, long_ago));
        assert!(handler.waited("", "t", "c", Some(1)) >= Duration::from_secs(700));
        assert!(handler.waited("", "t", "c", Some(2)) < Duration::from_secs(700));
        assert_eq!(handler.waited("", "t", "c", None), Duration::ZERO);
        assert!(handler.waiting.lock().unwrap()[""].is_empty());
    }

    /// Tables of the same name in two filer groups are different tables.
    #[test]
    fn a_filer_group_keeps_its_waits_when_another_drops_its_own() {
        let handler = TextIndexHandler::new(Arc::new(AdminCluster::default()));
        let long_ago = Instant::now()
            .checked_sub(Duration::from_secs(700))
            .unwrap();
        for group in ["g1", "g2"] {
            let waits = HashMap::from([("t/c".to_string(), (1, long_ago))]);
            handler
                .waiting
                .lock()
                .unwrap()
                .insert(group.to_string(), waits);
        }
        let g2_waited = || handler.waited("g2", "t", "c", Some(1)) >= Duration::from_secs(700);

        assert!(handler.waited("g1", "t", "c", Some(2)) < Duration::from_secs(700));
        assert!(g2_waited());
        handler.forget_unseen("g1", &Default::default(), &[]);
        assert!(handler.waiting.lock().unwrap()["g1"].is_empty());
        assert!(g2_waited());
        handler.waited("g1", "t", "c", None);
        assert!(g2_waited());
    }

    #[test]
    fn an_unreadable_table_keeps_its_waits() {
        let handler = TextIndexHandler::new(Arc::new(AdminCluster::default()));
        for key in ["t/a#1", "t/b#2", "u/c#3", "v/d#4"] {
            handler
                .waiting
                .lock()
                .unwrap()
                .entry(String::new())
                .or_default()
                .insert(key.to_string(), (1, Instant::now()));
        }
        let seen = ["t/a#1".to_string()].into_iter().collect();
        handler.forget_unseen("", &seen, &["u/".to_string()]);
        let mut kept: Vec<String> = handler.waiting.lock().unwrap()[""]
            .keys()
            .cloned()
            .collect();
        kept.sort();
        assert_eq!(kept, ["t/a#1", "u/c#3"]);
    }

    #[tokio::test]
    async fn a_removed_field_loses_its_index_and_column() {
        let dir = tempfile::tempdir().unwrap();
        let mut dataset = table(&dir, 1).await;
        let column = add_author(&mut dataset, "").await;
        text_index::update(&mut dataset, &[], &["author".into()])
            .await
            .unwrap();
        let work = pending(&dataset, &Thresholds::default(), &none_waited)
            .await
            .unwrap();
        assert_eq!(
            work,
            [("author".to_string(), Action::Remove, String::new())]
        );
        run(
            &mut dataset,
            "author",
            Action::Remove,
            1_000_000,
            Duration::ZERO,
        )
        .await
        .unwrap();
        assert!(dataset.schema().field(&column).is_none());
        assert!(
            metadata_index::segments(&dataset, &column)
                .await
                .unwrap()
                .is_empty()
        );
        assert!(text_index::fields_of(&dataset).is_empty());
    }

    #[tokio::test]
    async fn a_field_added_again_waits_afresh() {
        let dir = tempfile::tempdir().unwrap();
        let mut dataset = table(&dir, 1).await;
        let waits = |dataset: Dataset| async move {
            let seen = std::sync::Mutex::new(Vec::new());
            let waited = |column: &str, _: Option<usize>| {
                seen.lock().unwrap().push(column.to_string());
                Duration::ZERO
            };
            pending(&dataset, &Thresholds::default(), &waited)
                .await
                .unwrap();
            seen.into_inner().unwrap()
        };
        add_author(&mut dataset, "").await;
        dataset = upsert(dataset, 1000..1001).await;
        let first = waits(dataset.clone()).await;
        text_index::update(&mut dataset, &[], &["author".into()])
            .await
            .unwrap();
        run(
            &mut dataset,
            "author",
            Action::Remove,
            1_000_000,
            Duration::ZERO,
        )
        .await
        .unwrap();
        add_author(&mut dataset, "").await;
        dataset = upsert(dataset, 1001..1002).await;
        let second = waits(dataset).await;
        assert_eq!((first.len(), second.len()), (1, 1));
        assert_ne!(first, second);
    }

    #[tokio::test]
    async fn compaction_and_purge_keep_the_text_index() {
        let dir = tempfile::tempdir().unwrap();
        let mut dataset = table(&dir, 2).await;
        let column = add_author(&mut dataset, "").await;
        dataset.delete("key = 'k0' OR key = 'k1001'").await.unwrap();
        let mut live = rare(0..2000);
        live.retain(|k| k != "k0" && k != "k1001");
        assert_eq!(search(&dataset, &column, "rare").await, live);

        compact_files(
            &mut dataset,
            CompactionOptions {
                materialize_deletions_threshold: 0.0,
                ..Default::default()
            },
            None,
        )
        .await
        .unwrap();
        assert!(
            !metadata_index::segments(&dataset, &column)
                .await
                .unwrap()
                .is_empty()
        );
        assert!(
            metadata_index::unindexed(
                &dataset,
                &metadata_index::segments(&dataset, &column).await.unwrap()
            )
            .is_empty()
        );
        assert_eq!(search(&dataset, &column, "rare").await, live);

        dataset.delete("key = 'k10'").await.unwrap();
        live.retain(|k| k != "k10");
        crate::jobs::purge::purge(&mut dataset, "t1").await.unwrap();
        let segments = metadata_index::segments(&dataset, &column).await.unwrap();
        assert!(!segments.is_empty());
        assert!(metadata_index::unindexed(&dataset, &segments).is_empty());
        assert_eq!(search(&dataset, &column, "rare").await, live);
    }

    #[tokio::test]
    async fn the_sort_job_refuses_a_table_with_text_fields() {
        let dir = tempfile::tempdir().unwrap();
        let mut dataset = table(&dir, 1).await;
        assert_eq!(crate::jobs::sort::refuses(&dataset), None);
        crate::text_index::update(&mut dataset, &[("author".into(), String::new())], &[])
            .await
            .unwrap();
        assert!(crate::jobs::sort::refuses(&dataset).is_some());
        let dir = tempfile::tempdir().unwrap();
        let mut dataset = table(&dir, 1).await;
        add_author(&mut dataset, "").await;
        assert!(crate::jobs::sort::refuses(&dataset).is_some());
    }
}
