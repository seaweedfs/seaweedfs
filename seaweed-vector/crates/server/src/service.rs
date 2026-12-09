use anyhow::{Result, bail};
use arrow_array::{
    Array, ArrayRef, FixedSizeListArray, Float32Array, RecordBatch, StringArray, UInt64Array,
};
use arrow_schema::{DataType, Field, Schema};
use futures::TryStreamExt;
use lance::Dataset;
use lance::dataset::ProjectionRequest;
use lance::dataset::WriteParams;
use lance::dataset::{MergeInsertBuilder, WhenMatched, WhenNotMatched};
use lance::io::WrappingObjectStore;
use lance::session::Session;
use lance::table::format::Fragment;
use prost_types::{ListValue, Struct, Value, value::Kind};
use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tonic::{Request, Response, Status};
use weed_lance_worker::catalog::TableDescription;
use weed_lance_worker::dataset;
use weed_lance_worker::direct_read::{DirectReads, Wrappers};
use weed_lance_worker::jobs::vector_index::is_vector_table;
use weed_lance_worker::metadata_index;
use weed_lance_worker::page_lease;
use weed_lance_worker::text_index::{self, UpdateError};
use weed_vector_core::index;
use weed_vector_core::indexed_filter;
use weed_vector_core::maintenance::{self, PageLeaseError, SharedLease, SharedLeases};
use weed_vector_core::query::{self, Query};
use weed_vector_core::table::VectorTable;

use crate::pb::vector::{self as pb, vector_service_server::VectorService};
use crate::read_cache::ReadCache;

pub(crate) fn internal(err: impl Into<anyhow::Error>) -> Status {
    Status::internal(format!("{:#}", err.into()))
}

pub(crate) fn invalid(err: impl Into<anyhow::Error>) -> Status {
    Status::invalid_argument(format!("{:#}", err.into()))
}

/// How long a paged request may run from its start, read at `now`, and how
/// it fails past that: a first page until the token it issues expires,
/// retryable; a later page until its lease expires, as an expired token.
pub(crate) fn read_deadline(
    lease_seconds: u32,
    page_lease: &str,
    now: std::time::SystemTime,
) -> Option<(Duration, Status)> {
    if lease_seconds > 0 {
        return Some((
            Duration::from_secs(lease_seconds.into()).min(maintenance::MAX_PAGE_LEASE),
            Status::unavailable("the query outran the token it would issue; retry it"),
        ));
    }
    if page_lease.is_empty() {
        return None;
    }
    let Some(at) = page_lease::parts(page_lease).and_then(|(expiry, _)| expires_at(expiry)) else {
        return Some((
            Duration::ZERO,
            Status::invalid_argument(PageLeaseError::Invalid.to_string()),
        ));
    };
    Some((
        at.duration_since(now).unwrap_or_default(),
        Status::failed_precondition(PageLeaseError::Expired.to_string()),
    ))
}

/// When a lease expiring at Unix second `expiry` expires; None past what the
/// clock can hold, which no lease the engine takes reaches.
fn expires_at(expiry: u64) -> Option<std::time::SystemTime> {
    std::time::UNIX_EPOCH.checked_add(Duration::from_secs(expiry))
}

/// Whether the page lease `tag` is still live at `now`.
pub(crate) fn live(tag: &str, now: std::time::SystemTime) -> bool {
    page_lease::parts(tag)
        .and_then(|(expiry, _)| expires_at(expiry))
        .is_some_and(|at| at > now)
}

/// Runs a paged request under one deadline taken from its start: a first
/// page until the token it issues expires, a later page until its lease
/// expires. A request names a page lease or asks for one, not both, and a
/// result that completes past the deadline is refused.
pub(crate) async fn within_deadline<T, F>(
    lease_seconds: u32,
    page_lease: &str,
    digest: &str,
    started: std::time::Instant,
    request: impl FnOnce(Option<tokio::time::Instant>) -> F,
    issued: impl Fn(&T) -> &str,
) -> Result<T, Status>
where
    F: std::future::Future<Output = Result<T, Status>>,
{
    if !page_lease.is_empty() && lease_seconds > 0 {
        return Err(Status::invalid_argument(
            "a page request names a page lease or asks for one, not both",
        ));
    }
    if lease_seconds > 0 && !maintenance::valid_digest(digest) {
        return Err(Status::invalid_argument(
            PageLeaseError::Invalid.to_string(),
        ));
    }
    // The monotonic clock is read first, so converting a lease's time left
    // onto it cannot extend the deadline.
    let sampled = tokio::time::Instant::now();
    let Some((budget, expired)) =
        read_deadline(lease_seconds, page_lease, std::time::SystemTime::now())
    else {
        return request(None).await;
    };
    if budget.is_zero() {
        return Err(expired);
    }
    // A first page's budget runs from the request start; a later page's is
    // its lease's time left, read just now.
    let from = if lease_seconds > 0 {
        tokio::time::Instant::from_std(started)
    } else {
        sampled
    };
    let deadline = from + budget;
    match tokio::time::timeout_at(deadline, request(Some(deadline))).await {
        Ok(Ok(_)) | Err(_) if tokio::time::Instant::now() >= deadline => Err(expired),
        // A later page's own lease, read on the wall clock, must also have
        // held through the read.
        Ok(Ok(_)) if !page_lease.is_empty() && !live(page_lease, std::time::SystemTime::now()) => {
            Err(expired)
        }
        // The lease the response hands out must still be live as it is
        // accepted.
        Ok(Ok(response))
            if !issued(&response).is_empty()
                && !live(issued(&response), std::time::SystemTime::now()) =>
        {
            Err(Status::unavailable(
                "the page lease expired as it was taken; retry",
            ))
        }
        Ok(result) => result,
        Err(_) => Err(expired),
    }
}

/// Candidates a paged query fetches past top_k, at most top_k more.
pub(crate) const TIE_MARGIN: usize = 100;

/// Lance admits extra IVF probes in completion order, so a paged query
/// probes a fixed count and every page of it sees one candidate set.
pub(crate) async fn paged_probes(dataset: &Dataset, paged: bool) -> Result<Option<usize>, Status> {
    if !paged {
        return Ok(None);
    }
    Ok(index::default_probes(dataset, VECTOR_COLUMN)
        .await
        .map_err(internal)?
        .map(|probes| probes.max))
}

/// The most candidates a paged query fetches to see a run of equal
/// distances at its cut end.
pub(crate) const MAX_TIE_FETCH: usize = 100_000;

/// Whether a fetch of `fetched` candidates, sorted, may end inside the run
/// of equal distances at `cut`, so a wider fetch could change the cut.
pub(crate) fn ties_past_fetch(hits: &[query::Hit], cut: usize, fetched: usize) -> bool {
    cut > 0
        && hits.len() >= fetched
        && hits.len() > cut
        && hits[cut - 1].distance == hits[hits.len() - 1].distance
}

/// A paged request whose version cleanup removed once its page lease
/// expired gets the expired-lease error; any other pin failure is internal.
pub(crate) async fn pin_status(dataset: &Dataset, err: anyhow::Error, paged: bool) -> Status {
    let removed = match dataset.checkout_version(dataset.version().version).await {
        Ok(_) => false,
        Err(err) => open_status(err.into()).code() == tonic::Code::NotFound,
    };
    match (removed, paged) {
        (true, true) => Status::failed_precondition(format!("the page lease has expired: {err:#}")),
        // Cleanup removed the latest version between its open and its pin.
        (true, false) => Status::unavailable(format!("the version was replaced; retry: {err:#}")),
        _ => internal(err),
    }
}

fn open_status(err: anyhow::Error) -> Status {
    let missing = err.chain().any(|cause| {
        cause.downcast_ref::<lance::Error>().is_some_and(|e| {
            matches!(
                e,
                lance::Error::DatasetNotFound { .. }
                    | lance::Error::NotFound { .. }
                    | lance::Error::VersionNotFound { .. }
            )
        })
    });
    if missing {
        Status::not_found(format!("{:#}", err))
    } else {
        Status::unavailable(format!("{:#}", err))
    }
}

pub(crate) const KEY_COLUMN: &str = "key";
const METADATA_COLUMN: &str = "metadata";
pub(crate) const VECTOR_COLUMN: &str = "vector";
const ROW_ID_COLUMN: &str = "_rowid";
const DEFAULT_INDEX_CACHE_BYTES: usize = 1 << 30;
const DEFAULT_METADATA_CACHE_BYTES: usize = 256 << 20;
pub(crate) fn schema_for(
    dimension: usize,
    metric: pb::DistanceMetric,
    non_filterable: &[String],
) -> Arc<Schema> {
    let vector_field = Field::new(
        VECTOR_COLUMN,
        DataType::FixedSizeList(
            Arc::new(Field::new("item", DataType::Float32, false)),
            dimension as i32,
        ),
        false,
    )
    .with_metadata(
        [(
            "distance_metric".to_string(),
            metric.as_str_name().to_string(),
        )]
        .into_iter()
        .collect(),
    );
    // The arrow.json extension marks the Utf8 column as JSON: lance stores it
    // as jsonb, which is what the json_get_* filter functions take.
    let mut metadata_meta =
        HashMap::from_iter([("ARROW:extension:name".to_string(), "arrow.json".to_string())]);
    if !non_filterable.is_empty() {
        metadata_meta.insert(
            "non_filterable_metadata_keys".to_string(),
            serde_json::to_string(non_filterable).unwrap_or_default(),
        );
    }
    let metadata_field =
        Field::new(METADATA_COLUMN, DataType::Utf8, true).with_metadata(metadata_meta);
    Arc::new(Schema::new(vec![
        Field::new(KEY_COLUMN, DataType::Utf8, false),
        vector_field,
        metadata_field,
    ]))
}

/// The checked (key, language) pairs of `fields`.
fn text_fields_of(fields: &[pb::TextSearchField]) -> Result<Vec<(String, String)>, Status> {
    let pairs: Vec<(String, String)> = fields
        .iter()
        .map(|f| (f.key.clone(), f.language.clone()))
        .collect();
    if !pairs.is_empty() {
        text_index::check_update(&[], &pairs, &[])
            .map_err(|e| Status::invalid_argument(e.to_string()))?;
    }
    Ok(pairs)
}

/// The ACTIVE text-field columns a new table starts with.
fn text_columns(fields: &[(String, String)]) -> Vec<Field> {
    fields
        .iter()
        .enumerate()
        .map(|(n, (key, language))| {
            text_index::field(
                &format!("{}{n}", text_index::COLUMN_PREFIX),
                key,
                language,
                metadata_index::State::Ready,
            )
        })
        .collect()
}

fn text_search_response(dataset: &Dataset) -> pb::TextSearchFieldsResponse {
    pb::TextSearchFieldsResponse {
        fields: text_index::fields_of(dataset)
            .into_iter()
            .filter_map(|f| {
                Some(pb::TextSearchField {
                    status: f.status()?.to_string(),
                    key: f.key,
                    language: f.language,
                })
            })
            .collect(),
        version: dataset.version().version,
    }
}

fn update_status(err: anyhow::Error) -> Status {
    match err.downcast_ref::<UpdateError>() {
        Some(UpdateError::Busy(m)) => Status::aborted(m.clone()),
        Some(UpdateError::Invalid(m)) => Status::invalid_argument(m.clone()),
        None => internal(err),
    }
}

fn matches_index_schema(
    dataset: &Dataset,
    dimension: usize,
    metric: pb::DistanceMetric,
    non_filterable: &[String],
    text_fields: &[(String, String)],
) -> bool {
    let mut stored_text: Vec<(String, String)> =
        text_index::columns(&Schema::from(dataset.schema()))
            .into_iter()
            .map(|f| (f.key, f.language))
            .collect();
    let mut requested_text = text_fields.to_vec();
    stored_text.sort();
    requested_text.sort();
    if stored_text != requested_text {
        return false;
    }
    let Ok(layout) = VectorTable::resolve(dataset, Some(VECTOR_COLUMN), Some(KEY_COLUMN)) else {
        return false;
    };
    let schema = Schema::from(dataset.schema());
    let Ok(vector) = schema.field_with_name(VECTOR_COLUMN) else {
        return false;
    };
    let Ok(metadata) = schema.field_with_name(METADATA_COLUMN) else {
        return false;
    };
    let stored_keys = metadata
        .metadata()
        .get("non_filterable_metadata_keys")
        .map(|keys| serde_json::from_str::<Vec<String>>(keys))
        .transpose();
    let Ok(stored_keys) = stored_keys else {
        return false;
    };
    let mut stored_keys = stored_keys.unwrap_or_default();
    let mut requested_keys = non_filterable.to_vec();
    stored_keys.sort();
    requested_keys.sort();
    layout.dimension == dimension
        && vector.metadata().get("distance_metric").map(String::as_str)
            == Some(metric.as_str_name())
        && stored_keys == requested_keys
        && metadata
            .metadata()
            .get("ARROW:extension:name")
            .is_some_and(|name| name == "lance.json")
}

fn batch_of(vectors: &[pb::Vector], dimension: usize, schema: Arc<Schema>) -> Result<RecordBatch> {
    let mut seen = std::collections::HashSet::new();
    for vector in vectors {
        if !seen.insert(vector.key.as_str()) {
            bail!("duplicate key in request: {}", vector.key);
        }
    }
    let keys = StringArray::from(vectors.iter().map(|v| v.key.as_str()).collect::<Vec<_>>());
    // Check every vector's length before flattening: equal totals would
    // still let a short vector borrow from the next one's values.
    if vectors.iter().any(|v| v.data.len() != dimension) {
        bail!("a vector's data length does not match the index dimension");
    }
    let flat = vectors
        .iter()
        .flat_map(|v| v.data.iter().copied())
        .collect::<Vec<_>>();
    let values: ArrayRef = Arc::new(Float32Array::from(flat));
    // Lance stores the list item as nullable even when the write schema
    // declared it non-null, so the child field must come from the batch's
    // schema rather than a fixed declaration.
    let DataType::FixedSizeList(item_field, _) = schema
        .field_with_name(VECTOR_COLUMN)
        .map_err(anyhow::Error::from)?
        .data_type()
    else {
        bail!("vector column is not a fixed-size list");
    };
    let vectors_array =
        FixedSizeListArray::try_new(item_field.clone(), dimension as i32, values, None)?;
    let json: Vec<Option<serde_json::Value>> = vectors
        .iter()
        .map(|v| v.metadata.as_ref().map(struct_to_json))
        .collect();
    let metas = json
        .iter()
        .map(|m| m.as_ref().map(serde_json::to_string).transpose())
        .collect::<Result<Vec<_>, _>>()?;
    // The stored column is lance's jsonb (LargeBinary) once the field carries
    // the arrow.json extension; encode the strings, else keep the Utf8 batch.
    let metadata_array: ArrayRef = match schema
        .field_with_name(METADATA_COLUMN)
        .map(|f| f.data_type())
    {
        Ok(DataType::LargeBinary) => {
            Arc::new(lance_arrow::json::JsonArray::try_from_iter(metas)?.into_inner())
        }
        _ => Arc::new(StringArray::from(metas)),
    };
    let (keys, vectors_array): (ArrayRef, ArrayRef) = (Arc::new(keys), Arc::new(vectors_array));
    // An indexed metadata key's column is derived from the row's metadata,
    // whatever the key's state.
    let columns = schema
        .fields()
        .iter()
        .map(|field| match field.name().as_str() {
            KEY_COLUMN => Ok(keys.clone()),
            VECTOR_COLUMN => Ok(vectors_array.clone()),
            METADATA_COLUMN => Ok(metadata_array.clone()),
            name => match metadata_index::derived_key(field) {
                Some(indexed) => Ok(metadata_index::column_from_json(
                    json.iter().map(Option::as_ref),
                    &indexed.key,
                )),
                None => bail!("the table has a column {name} that PutVectors cannot fill"),
            },
        })
        .collect::<Result<Vec<_>>>()?;
    RecordBatch::try_new(schema, columns).map_err(Into::into)
}

/// Upserts `vectors` by key into `dataset`, the version the request opened,
/// then fills the indexed-key columns a concurrent column add left empty.
pub(crate) async fn write_vectors(
    dataset: Dataset,
    vectors: &[pb::Vector],
) -> Result<Dataset, Status> {
    let written = Arc::new(Into::<arrow_schema::Schema>::into(dataset.schema()));
    let dataset = merge_vectors(dataset, vectors).await?;
    let keys: Vec<String> = vectors.iter().map(|v| v.key.clone()).collect();
    heal_columns(dataset, &written, &keys)
        .await
        .map_err(internal)
}

/// The upsert itself, in the schema of the version `dataset` is at.
pub(crate) async fn merge_vectors(
    dataset: Dataset,
    vectors: &[pb::Vector],
) -> Result<Dataset, Status> {
    let dimension = VectorTable::resolve(&dataset, None, Some(KEY_COLUMN))
        .map_err(invalid)?
        .dimension;
    let batch = batch_of(
        vectors,
        dimension,
        Arc::new(Into::<arrow_schema::Schema>::into(dataset.schema())),
    )
    .map_err(invalid)?;
    // Upsert by key in one merge commit: no window where the old rows are
    // already deleted, and a losing writer fails the request instead of
    // leaving duplicate keys.
    let mut builder = MergeInsertBuilder::try_new(Arc::new(dataset), vec![KEY_COLUMN.to_string()])
        .map_err(internal)?;
    builder.when_matched(WhenMatched::UpdateAll);
    builder.when_not_matched(WhenNotMatched::InsertAll);
    let (dataset, _stats) = builder
        .try_build()
        .map_err(internal)?
        .execute_batches(vec![batch])
        .await
        .map_err(internal)?;
    Ok(Arc::unwrap_or_clone(dataset))
}

/// Attempts [`heal_columns`] makes against writes committing meanwhile.
const HEAL_ATTEMPTS: usize = 10;

/// Lance rebases a write onto a column add committed after the write opened
/// its version: the rows it inserted hold NULL in the new column and the
/// rows it updated keep the value derived from their old metadata. Derive
/// such columns again for the rows of `keys` from their stored metadata.
pub(crate) async fn heal_columns(
    mut dataset: Dataset,
    written: &Schema,
    keys: &[String],
) -> Result<Dataset> {
    for _ in 0..HEAL_ATTEMPTS {
        let schema: Schema = dataset.schema().into();
        let missing: Vec<metadata_index::IndexedKey> = metadata_index::derived_keys(&schema)
            .into_iter()
            .filter(|k| written.field_with_name(&k.column).is_err())
            .collect();
        if missing.is_empty() || keys.is_empty() {
            return Ok(dataset);
        }
        let mut scanner = dataset.scan();
        scanner
            .filter(&key_list(keys))?
            .project(&[KEY_COLUMN, METADATA_COLUMN])?;
        let rows: Vec<RecordBatch> = scanner.try_into_stream().await?.try_collect().await?;
        let mut fields = vec![schema.field_with_name(KEY_COLUMN)?.clone()];
        for k in &missing {
            fields.push(schema.field_with_name(&k.column)?.clone());
        }
        let patch_schema = Arc::new(Schema::new(fields));
        let mut patches = Vec::new();
        for batch in rows.iter().filter(|b| b.num_rows() > 0) {
            let (Some(keys), Some(metadata)) = (
                batch.column_by_name(KEY_COLUMN),
                batch.column_by_name(METADATA_COLUMN),
            ) else {
                bail!("the scan did not return keys and metadata");
            };
            let mut columns = vec![keys.clone()];
            for k in &missing {
                columns.push(metadata_index::column_from_metadata(
                    metadata.as_ref(),
                    &k.key,
                )?);
            }
            patches.push(RecordBatch::try_new(patch_schema.clone(), columns)?);
        }
        if patches.is_empty() {
            return Ok(dataset);
        }
        // Lance's own retry would join these values onto rows a later write
        // replaced; derive them again from the version that write left.
        let mut builder =
            MergeInsertBuilder::try_new(Arc::new(dataset.clone()), vec![KEY_COLUMN.to_string()])?;
        builder
            .when_matched(WhenMatched::UpdateAll)
            .when_not_matched(WhenNotMatched::DoNothing)
            .conflict_retries(0);
        match builder.try_build()?.execute_batches(patches).await {
            Ok((healed, _stats)) => {
                tracing::info!(
                    rows = rows.iter().map(|b| b.num_rows()).sum::<usize>(),
                    "derived indexed metadata key columns a concurrent column add left stale"
                );
                return Ok(Arc::unwrap_or_clone(healed));
            }
            Err(lance::Error::TooMuchWriteContention { .. }) => dataset.checkout_latest().await?,
            Err(e) => return Err(e.into()),
        }
    }
    bail!("writes kept replacing the rows while their indexed key columns were derived")
}

/// The indexed metadata keys `dataset` records, requested ones first.
async fn metadata_keys(dataset: &Dataset) -> Result<pb::MetadataKeysResponse> {
    let rows: u64 = dataset
        .fragments()
        .iter()
        .map(|f| f.num_rows().unwrap_or(0) as u64)
        .sum();
    let mut keys: Vec<pb::MetadataKey> = metadata_index::requests(dataset)
        .into_iter()
        .map(|key| pb::MetadataKey {
            key,
            state: "requested".to_string(),
            rows,
            ..Default::default()
        })
        .collect();
    for key in metadata_index::keys_of(dataset) {
        let segments = metadata_index::segments(dataset, &key.column).await?;
        keys.push(pb::MetadataKey {
            state: key.state.map_or("unknown", |s| s.as_str()).to_string(),
            indexed_rows: segments.iter().map(|s| s.rows).sum(),
            index_bytes: segments.iter().map(|s| s.bytes).sum(),
            segments: segments.len() as u32,
            rows,
            key: key.key,
            column: key.column,
        });
    }
    let vector_index = match index::index_names(dataset, VECTOR_COLUMN).await?.first() {
        Some(name) => {
            weed_lance_worker::vector_index::index_settings(dataset, name)
                .await?
                .index_type
        }
        None => String::new(),
    };
    Ok(pb::MetadataKeysResponse {
        keys,
        version: dataset.version().version,
        rows,
        vector_index,
    })
}

fn struct_to_json(s: &Struct) -> serde_json::Value {
    serde_json::Value::Object(
        s.fields
            .iter()
            .map(|(k, v)| (k.clone(), value_to_json(v)))
            .collect(),
    )
}

fn value_to_json(v: &Value) -> serde_json::Value {
    match &v.kind {
        None | Some(Kind::NullValue(_)) => serde_json::Value::Null,
        Some(Kind::NumberValue(n)) => serde_json::json!(n),
        Some(Kind::StringValue(s)) => serde_json::json!(s),
        Some(Kind::BoolValue(b)) => serde_json::json!(b),
        Some(Kind::StructValue(s)) => struct_to_json(s),
        Some(Kind::ListValue(l)) => {
            serde_json::Value::Array(l.values.iter().map(value_to_json).collect())
        }
    }
}

fn json_to_value(v: serde_json::Value) -> Value {
    let kind = match v {
        serde_json::Value::Null => Kind::NullValue(0),
        serde_json::Value::Bool(b) => Kind::BoolValue(b),
        serde_json::Value::Number(n) => Kind::NumberValue(n.as_f64().unwrap_or(0.0)),
        serde_json::Value::String(s) => Kind::StringValue(s),
        serde_json::Value::Array(items) => Kind::ListValue(ListValue {
            values: items.into_iter().map(json_to_value).collect(),
        }),
        serde_json::Value::Object(map) => Kind::StructValue(json_to_struct(map)),
    };
    Value { kind: Some(kind) }
}

pub(crate) fn json_to_struct(map: serde_json::Map<String, serde_json::Value>) -> Struct {
    Struct {
        fields: map
            .into_iter()
            .map(|(k, v)| (k, json_to_value(v)))
            .collect::<BTreeMap<_, _>>(),
    }
}

fn parse_struct(s: &str) -> Result<Struct> {
    let v: serde_json::Value = serde_json::from_str(s)?;
    match v {
        serde_json::Value::Object(map) => Ok(json_to_struct(map)),
        _ => bail!("metadata is not a JSON object"),
    }
}

fn key_list(keys: &[String]) -> String {
    format!(
        "`{KEY_COLUMN}` in ({})",
        keys.iter()
            .map(|k| format!("'{}'", k.replace('\'', "''")))
            .collect::<Vec<_>>()
            .join(", ")
    )
}

/// The columns a GetVectors or ListVectors response carries.
fn projection(return_data: bool, return_metadata: bool) -> Vec<String> {
    let mut columns = vec![KEY_COLUMN.to_string()];
    if return_data {
        columns.push(VECTOR_COLUMN.to_string());
    }
    if return_metadata {
        columns.push(METADATA_COLUMN.to_string());
    }
    columns
}

/// The fragments holding live rows `offset..offset + rows` in scan order, and
/// where `offset` falls in the first of them. A scan reads every listed
/// fragment's deletion file, so a page names only its own. None when the
/// manifest lacks a fragment's live row count.
fn page_fragments(dataset: &Dataset, offset: u64, rows: u64) -> Option<(Vec<Fragment>, u64)> {
    dataset.manifest().writer_version.as_ref()?;
    let (mut start, mut skip, mut out) = (0u64, 0u64, Vec::new());
    for fragment in dataset.fragments().iter() {
        if start >= offset.saturating_add(rows) {
            break;
        }
        let live = fragment.num_rows()? as u64;
        if start + live > offset {
            if out.is_empty() {
                skip = offset - start;
            }
            out.push(fragment.clone());
        }
        start += live;
    }
    Some((out, skip))
}

/// Live rows `offset..offset + rows` in scan order, projected to `columns`.
async fn list_page(
    dataset: &Dataset,
    columns: &[String],
    offset: u64,
    rows: u64,
) -> Result<Vec<RecordBatch>> {
    let mut scanner = dataset.scan();
    scanner.project(columns)?;
    let skip = match page_fragments(dataset, offset, rows) {
        Some((fragments, skip)) => {
            scanner.with_fragments(fragments);
            skip
        }
        None => offset,
    };
    scanner.limit(Some(rows as i64), Some(skip as i64))?;
    Ok(scanner.try_into_stream().await?.try_collect().await?)
}

/// The AWS ListVectors segmentCount limit.
const MAX_SEGMENTS: u64 = 16;

/// Up to `page` rows whose position modulo `count` is `index`, from position
/// `offset`, and the position to resume from. Keys are read across the
/// stride; the other columns only for the rows kept.
async fn list_segment(
    dataset: &Dataset,
    columns: &[String],
    offset: u64,
    page: u64,
    count: u64,
    index: u64,
) -> Result<(Vec<RecordBatch>, Option<u64>)> {
    let first = offset.saturating_add((index + count - offset % count) % count);
    let stride = vec![KEY_COLUMN.to_string(), ROW_ID_COLUMN.to_string()];
    let batches = list_page(dataset, &stride, first, page * count).await?;
    let (mut keys, mut row_ids, mut scanned) = (Vec::new(), Vec::new(), 0u64);
    for batch in &batches {
        let (Some(batch_keys), Some(ids)) = (
            batch
                .column_by_name(KEY_COLUMN)
                .and_then(|c| c.as_any().downcast_ref::<StringArray>()),
            batch
                .column_by_name(ROW_ID_COLUMN)
                .and_then(|c| c.as_any().downcast_ref::<UInt64Array>()),
        ) else {
            bail!("the scan did not return keys and row ids");
        };
        for i in 0..batch.num_rows() {
            if (scanned + i as u64) % count == 0 {
                keys.push(batch_keys.value(i).to_string());
                row_ids.push(ids.value(i));
            }
        }
        scanned += batch.num_rows() as u64;
    }
    let next = (row_ids.len() as u64 == page && scanned > (page - 1) * count + 1)
        .then(|| first.saturating_add((page - 1) * count + 1));
    if row_ids.is_empty() {
        return Ok((Vec::new(), next));
    }
    if columns.len() == 1 {
        let keys: ArrayRef = Arc::new(StringArray::from(keys));
        return Ok((
            vec![RecordBatch::try_from_iter([(KEY_COLUMN, keys)])?],
            next,
        ));
    }
    let projection = ProjectionRequest::from_columns(columns, dataset.schema());
    Ok((vec![dataset.take_rows(&row_ids, projection).await?], next))
}

fn rows_as_vectors(
    batches: &[RecordBatch],
    return_data: bool,
    return_metadata: bool,
) -> Vec<pb::Vector> {
    let mut out = Vec::new();
    for batch in batches {
        let Some(keys) = batch
            .column_by_name(KEY_COLUMN)
            .and_then(|c| c.as_any().downcast_ref::<StringArray>())
        else {
            continue;
        };
        let vectors = batch
            .column_by_name(VECTOR_COLUMN)
            .and_then(|c| c.as_any().downcast_ref::<FixedSizeListArray>());
        let metas = batch
            .column_by_name(METADATA_COLUMN)
            .and_then(|c| c.as_any().downcast_ref::<StringArray>());
        for i in 0..batch.num_rows() {
            let data = match (return_data, vectors) {
                (true, Some(list)) => list
                    .value(i)
                    .as_any()
                    .downcast_ref::<Float32Array>()
                    .map(|a| a.values().to_vec())
                    .unwrap_or_default(),
                _ => Vec::new(),
            };
            let metadata = match (return_metadata, metas) {
                (true, Some(m)) if !m.is_null(i) => parse_struct(m.value(i)).ok(),
                _ => None,
            };
            out.push(pb::Vector {
                key: keys.value(i).to_string(),
                data,
                metadata,
            });
        }
    }
    out
}

/// Refuses a table of an SSE-S3 bucket when the engine's storage has no key
/// to read or write it with, rather than failing inside Lance.
fn sse_s3_ready(sse_s3: bool, key_configured: Option<bool>) -> Result<(), Status> {
    if sse_s3 && key_configured == Some(false) {
        return Err(Status::failed_precondition(
            "the bucket encrypts with SSE-S3, which needs s3.sse.kek or s3.sse.key for the \
             engine as for the S3 gateway",
        ));
    }
    Ok(())
}

/// The description a gateway sent with the table. Only a vector index at its
/// colocated path is taken, since the engine is that path's writer already;
/// any other location would point the engine at storage the catalog does not
/// know.
fn resolved(table: &pb::Table, schemes: &[&str]) -> Option<TableDescription> {
    // Each id part is one path component; `..` would resolve the colocated
    // path elsewhere on the filer.
    if !table
        .id
        .iter()
        .all(|part| !part.is_empty() && part != "." && part != ".." && !part.contains('/'))
    {
        return None;
    }
    let colocated = dataset::table_location(&table.id)?;
    let path = colocated.strip_prefix("s3://")?;
    let location = table.location.trim_end_matches('/');
    let trusted = is_vector_table(&table.id)
        && schemes
            .iter()
            .any(|scheme| location == format!("{scheme}://{path}"));
    trusted.then(|| TableDescription {
        location: location.to_string(),
        storage_options: dataset::unsigned_options(),
        managed_versioning: false,
    })
}

/// Marks the table an index was created as, in its schema metadata, which
/// every later version keeps.
const TABLE_ID_KEY: &str = "weed_vector_table_id";

/// The table a dataset was created as; empty for one created before tables
/// were marked.
pub(crate) fn table_id(dataset: &Dataset) -> &str {
    dataset
        .schema()
        .metadata
        .get(TABLE_ID_KEY)
        .map_or("", String::as_str)
}

/// The session reads share, and the table each location held when this
/// session first read it. Lance keys some of its caches by location and
/// version alone, and an index dropped and created again at its location
/// numbers its versions from 1 again, so a session that sees a location hold
/// another table starts over.
pub(crate) struct Reads {
    pub(crate) session: Arc<Session>,
    generation: u64,
    tables: HashMap<String, String>,
}

/// Opened tables kept for the next read of them.
const MAX_HANDLES: u64 = 1024;

fn handle_key(table: &pb::Table) -> (String, bool) {
    (table.location.clone(), table.sse_s3)
}

/// Locations a session remembers before it starts over.
const MAX_READ_TABLES: usize = 100_000;

impl Reads {
    fn new(index_bytes: usize, metadata_bytes: usize) -> Self {
        Self {
            session: Arc::new(Session::new(
                index_bytes,
                metadata_bytes,
                Default::default(),
            )),
            generation: 0,
            tables: HashMap::new(),
        }
    }

    /// Whether a dataset of `table_id` at `location`, opened in this session,
    /// may be read. Otherwise the session was replaced and the caller opens
    /// the table again.
    fn admit(&mut self, location: &str, table_id: &str, (index, metadata): (usize, usize)) -> bool {
        match self.tables.get(location) {
            Some(seen) if seen == table_id => return true,
            None if self.tables.len() < MAX_READ_TABLES => {
                self.tables
                    .insert(location.to_string(), table_id.to_string());
                return true;
            }
            _ => {}
        }
        let generation = self.generation + 1;
        *self = Self::new(index, metadata);
        self.generation = generation;
        false
    }
}

pub struct VectorServer {
    storage: Option<DirectReads>,
    read_cache: Option<ReadCache>,
    /// Lance's index and metadata caches, shared by every request that only
    /// reads. Writes open in a session of their own.
    pub(crate) reads: Mutex<Reads>,
    /// A table opened by an earlier read, by location and encryption, with
    /// the generation of the session it was opened in.
    pub(crate) handles: moka::sync::Cache<(String, bool), (u64, Dataset)>,
    lance_cache_bytes: (usize, usize),
    leases: SharedLeases,
    pub(crate) exact_match_limit: Option<usize>,
    pub(crate) max_tie_fetch: usize,
    pub(crate) filter_stats: crate::filter_stats::FilterStats,
    /// URI schemes a table's location may have.
    schemes: &'static [&'static str],
}

impl Default for VectorServer {
    fn default() -> Self {
        Self::new()
    }
}

impl VectorServer {
    pub fn new() -> Self {
        Self {
            storage: None,
            read_cache: None,
            reads: Mutex::new(Reads::new(
                DEFAULT_INDEX_CACHE_BYTES,
                DEFAULT_METADATA_CACHE_BYTES,
            )),
            lance_cache_bytes: (DEFAULT_INDEX_CACHE_BYTES, DEFAULT_METADATA_CACHE_BYTES),
            handles: moka::sync::Cache::new(MAX_HANDLES),
            leases: SharedLeases::default(),
            exact_match_limit: None,
            max_tie_fetch: MAX_TIE_FETCH,
            filter_stats: Default::default(),
            schemes: &["s3"],
        }
    }

    /// Tables on an in-process store, for tests.
    #[cfg(test)]
    pub(crate) fn with_schemes(mut self, schemes: &'static [&'static str]) -> Self {
        self.schemes = schemes;
        self
    }

    /// Matches of a filter's indexed metadata keys scored exactly instead of
    /// searched through the vector index, at most; None keeps the default.
    #[cfg(test)]
    pub(crate) fn with_exact_match_limit(mut self, limit: Option<usize>) -> Self {
        self.exact_match_limit = limit;
        self
    }

    #[cfg(test)]
    pub(crate) fn with_max_tie_fetch(mut self, rows: usize) -> Self {
        self.max_tie_fetch = rows;
        self
    }

    /// Keep tables on the filers and volume servers, not through the gateway.
    /// Unset only for tests on an in-process store.
    pub fn with_storage(mut self, storage: DirectReads) -> Self {
        self.storage = Some(storage);
        self
    }

    /// Bytes of loaded indexes and of table metadata kept across reads.
    pub fn with_lance_caches(mut self, index_bytes: usize, metadata_bytes: usize) -> Self {
        self.reads = Mutex::new(Reads::new(index_bytes, metadata_bytes));
        self.lance_cache_bytes = (index_bytes, metadata_bytes);
        self
    }

    /// Serve repeated reads of write-once table files from `cache`.
    pub fn with_read_cache(mut self, cache: ReadCache) -> Self {
        self.read_cache = Some(cache);
        self
    }

    /// The table as the gateway resolved it. A request that names no
    /// location, another location than the index's own, or storage options
    /// the engine's credentials must not be used with is refused.
    fn describe(&self, table: &pb::Table) -> Result<TableDescription, Status> {
        if table.location.is_empty() {
            return Err(Status::invalid_argument("the table names no location"));
        }
        let description = resolved(table, self.schemes).ok_or_else(|| {
            Status::permission_denied(format!(
                "{} is not the location of index {}",
                table.location,
                table.id.join("/")
            ))
        })?;
        sse_s3_ready(
            table.sse_s3,
            self.storage.as_ref().map(|s| s.sse_s3_configured()),
        )?;
        Ok(description)
    }

    /// The store Lance opens a table with: direct storage innermost, the read
    /// cache outside it so a hit never reaches storage.
    fn wrapper(&self, table: &pb::Table) -> Option<Arc<dyn WrappingObjectStore>> {
        let mut wrappers: Vec<Arc<dyn WrappingObjectStore>> = Vec::new();
        if let Some(storage) = &self.storage {
            wrappers.push(Arc::new(storage.encrypting(table.sse_s3)));
        }
        if let Some(cache) = &self.read_cache {
            wrappers.push(Arc::new(cache.clone()));
        }
        (!wrappers.is_empty()).then(|| Arc::new(Wrappers(wrappers)) as Arc<dyn WrappingObjectStore>)
    }

    async fn open(&self, table: &pb::Table) -> Result<Dataset, Status> {
        self.open_in(table, None).await
    }

    /// [`Self::open`] in the shared session, for a request that only reads.
    async fn open_to_read(&self, table: &pb::Table) -> Result<Dataset, Status> {
        loop {
            let (session, generation) = {
                let reads = self.reads.lock().unwrap();
                (reads.session.clone(), reads.generation)
            };
            let dataset = match self.handle(table, generation).await? {
                Some(dataset) => dataset,
                None => {
                    let dataset = self.open_in(table, Some(session)).await?;
                    // Under the lock, so no handle of a replaced session
                    // lands after the replacement cleared them.
                    let reads = self.reads.lock().unwrap();
                    if table.version == 0 && reads.generation == generation {
                        self.handles
                            .insert(handle_key(table), (generation, dataset.clone()));
                    }
                    dataset
                }
            };
            let mut reads = self.reads.lock().unwrap();
            if reads.generation != generation {
                continue;
            }
            if reads.admit(&table.location, table_id(&dataset), self.lance_cache_bytes) {
                return Ok(dataset);
            }
            // The handles hold the replaced session and its caches.
            self.handles.invalidate_all();
        }
    }

    /// The table from the handle an earlier read of it left in this session,
    /// moved to the version asked for: the latest costs a listing of its
    /// versions, not a new store and manifest read.
    async fn handle(&self, table: &pb::Table, generation: u64) -> Result<Option<Dataset>, Status> {
        self.describe(table)?;
        let key = handle_key(table);
        let Some((at, mut dataset)) = self.handles.get(&key) else {
            return Ok(None);
        };
        if at != generation {
            return Ok(None);
        }
        let moved = match table.version {
            0 => dataset.checkout_latest().await.map(|()| dataset),
            version => dataset.checkout_version(version).await,
        };
        moved.map(Some).map_err(|err| {
            let status = open_status(err.into());
            // A version gone from the table, such as an expired page token's,
            // leaves the handle good for every other read.
            if table.version == 0 || status.code() != tonic::Code::NotFound {
                self.handles.invalidate(&key);
            }
            status
        })
    }

    async fn open_in(
        &self,
        table: &pb::Table,
        session: Option<Arc<Session>>,
    ) -> Result<Dataset, Status> {
        let description = self.describe(table)?;
        let wrapper = self.wrapper(table);
        let mut dataset = dataset::open_at(&description, wrapper, session)
            .await
            .map_err(open_status)?;
        if table.version != 0 {
            dataset = dataset
                .checkout_version(table.version)
                .await
                .map_err(|err| open_status(err.into()))?;
        }
        Ok(dataset)
    }
}

#[tonic::async_trait]
impl VectorService for VectorServer {
    async fn create_index(
        &self,
        request: Request<pb::CreateIndexRequest>,
    ) -> Result<Response<pb::CreateIndexResponse>, Status> {
        let req = request.into_inner();
        let metric = req.distance_metric();
        let table = req
            .table
            .ok_or_else(|| Status::invalid_argument("missing table"))?;
        let dimension = req.dimension as usize;
        // S3 Vectors caps at 4096; reject beyond it instead of letting an
        // oversized request build a huge Arrow schema.
        if dimension == 0 || dimension > 4096 {
            return Err(Status::invalid_argument("dimension must be 1..=4096"));
        }
        // The gateway has already created the table through the catalog.
        let description = self.describe(&table)?;
        let text_fields = text_fields_of(&req.text_search_fields)?;
        let schema = schema_for(dimension, metric, &req.non_filterable_metadata_keys);
        let mut fields: Vec<Field> = schema.fields().iter().map(|f| f.as_ref().clone()).collect();
        fields.extend(text_columns(&text_fields));
        let schema = Arc::new(Schema::new_with_metadata(
            fields,
            HashMap::from([(
                TABLE_ID_KEY.to_string(),
                uuid::Uuid::new_v4().simple().to_string(),
            )]),
        ));
        let empty = RecordBatch::new_empty(schema.clone());
        let reader = arrow_array::RecordBatchIterator::new(vec![Ok(empty)].into_iter(), schema);
        let dataset = Dataset::write(
            reader,
            &description.location,
            Some(WriteParams {
                store_params: Some(dataset::store_params(self.wrapper(&table))),
                ..Default::default()
            }),
        )
        .await;
        let dataset = match dataset {
            Ok(dataset) => {
                self.filter_stats
                    .forget(&table.id.join("/"), table_id(&dataset));
                dataset
            }
            Err(error) => match self.open(&table).await {
                Ok(existing)
                    if matches_index_schema(
                        &existing,
                        dimension,
                        metric,
                        &req.non_filterable_metadata_keys,
                        &text_fields,
                    ) =>
                {
                    existing
                }
                Ok(_) => {
                    return Err(Status::already_exists(
                        "index exists with a different schema",
                    ));
                }
                Err(_) => return Err(internal(error)),
            },
        };
        Ok(Response::new(pb::CreateIndexResponse {
            version: dataset.version().version,
        }))
    }

    async fn drop_index(
        &self,
        request: Request<pb::DropIndexRequest>,
    ) -> Result<Response<pb::DropIndexResponse>, Status> {
        let req = request.into_inner();
        let table = req
            .table
            .ok_or_else(|| Status::invalid_argument("missing table"))?;
        // describe() already refused any location but the index's own.
        let description = self.describe(&table)?;
        match &self.storage {
            Some(storage) => storage
                .remove_table(&description.location)
                .await
                .map_err(internal)?,
            None => {
                let (store, path) = lance::io::ObjectStore::from_uri_and_params(
                    Arc::new(lance::io::ObjectStoreRegistry::default()),
                    &description.location,
                    &dataset::store_params(self.wrapper(&table)),
                )
                .await
                .map_err(internal)?;
                store.remove_dir_all(path).await.map_err(internal)?;
            }
        }
        self.filter_stats.forget(&table.id.join("/"), "");
        Ok(Response::new(pb::DropIndexResponse {}))
    }

    async fn put_vectors(
        &self,
        request: Request<pb::PutVectorsRequest>,
    ) -> Result<Response<pb::PutVectorsResponse>, Status> {
        let req = request.into_inner();
        let table = req
            .table
            .ok_or_else(|| Status::invalid_argument("missing table"))?;
        if table.version != 0 {
            return Err(Status::invalid_argument("a write takes no table version"));
        }
        // A write commits within its deadline of opening the table or not
        // at all: a key's column add waits longer than that before the key
        // is ready, so a write that opened before the add has committed,
        // and been derived again, before any query uses the key.
        let merged = tokio::time::timeout(metadata_index::WRITE_DEADLINE, async {
            let dataset = self.open(&table).await?;
            if req.vectors.is_empty() {
                return Ok::<_, Status>((dataset, None));
            }
            let written = Arc::new(Into::<arrow_schema::Schema>::into(dataset.schema()));
            Ok((merge_vectors(dataset, &req.vectors).await?, Some(written)))
        })
        .await
        .map_err(|_| {
            Status::deadline_exceeded(format!(
                "PutVectors took longer than {:?} to commit",
                metadata_index::WRITE_DEADLINE
            ))
        })??;
        let dataset = match merged {
            (dataset, Some(written)) => {
                let keys: Vec<String> = req.vectors.iter().map(|v| v.key.clone()).collect();
                heal_columns(dataset, &written, &keys)
                    .await
                    .map_err(internal)?
            }
            (dataset, None) => dataset,
        };
        Ok(Response::new(pb::PutVectorsResponse {
            version: dataset.version().version,
        }))
    }

    async fn get_vectors(
        &self,
        request: Request<pb::GetVectorsRequest>,
    ) -> Result<Response<pb::GetVectorsResponse>, Status> {
        let req = request.into_inner();
        let table = req
            .table
            .ok_or_else(|| Status::invalid_argument("missing table"))?;
        let dataset = self.open_to_read(&table).await?;
        // Lease the resolved version so maintenance cannot reclaim its files
        // while this query runs against it.
        let _lease = self.leases.try_pin(&dataset).await.map_err(internal)?;
        let resolved = VectorTable::resolve(&dataset, None, Some(KEY_COLUMN)).map_err(invalid)?;
        let columns = projection(req.return_data, req.return_metadata);
        let batches = query::get(&dataset, &resolved, &req.keys, Some(&columns))
            .await
            .map_err(internal)?;
        Ok(Response::new(pb::GetVectorsResponse {
            vectors: rows_as_vectors(&batches, req.return_data, req.return_metadata),
        }))
    }

    async fn delete_vectors(
        &self,
        request: Request<pb::DeleteVectorsRequest>,
    ) -> Result<Response<pb::DeleteVectorsResponse>, Status> {
        let req = request.into_inner();
        let table = req
            .table
            .ok_or_else(|| Status::invalid_argument("missing table"))?;
        let mut dataset = self.open(&table).await?;
        if !req.keys.is_empty() {
            dataset
                .delete(&key_list(&req.keys))
                .await
                .map_err(internal)?;
        }
        Ok(Response::new(pb::DeleteVectorsResponse {
            version: dataset.version().version,
        }))
    }

    async fn list_vectors(
        &self,
        request: Request<pb::ListVectorsRequest>,
    ) -> Result<Response<pb::ListVectorsResponse>, Status> {
        let req = request.into_inner();
        let table = req
            .table
            .ok_or_else(|| Status::invalid_argument("missing table"))?;
        let segments = req.segment_count as u64;
        if segments > MAX_SEGMENTS || (segments > 0 && req.segment_index as u64 >= segments) {
            return Err(Status::invalid_argument(format!(
                "segment_index must be below segment_count, which is at most {MAX_SEGMENTS}"
            )));
        }
        let dataset = self.open_to_read(&table).await?;
        let offset: u64 = if req.next_token.is_empty() {
            0
        } else {
            req.next_token
                .parse()
                .map_err(|_| Status::invalid_argument("invalid next_token"))?
        };
        let columns = projection(req.return_data, req.return_metadata);
        // An unset max_results arrives as 0; page it like S3 Vectors does.
        const DEFAULT_PAGE: u32 = 500;
        const MAX_PAGE: u32 = 1000;
        let page = match req.max_results {
            0 => DEFAULT_PAGE,
            n => n.min(MAX_PAGE),
        };
        // A purge keeps only the latest version, so lease the one this page reads.
        let _lease = self.leases.try_pin(&dataset).await.map_err(internal)?;
        if segments > 1 {
            let (vectors, next) = list_segment(
                &dataset,
                &columns,
                offset,
                page as u64,
                segments,
                req.segment_index as u64,
            )
            .await
            .map_err(internal)?;
            return Ok(Response::new(pb::ListVectorsResponse {
                vectors: rows_as_vectors(&vectors, req.return_data, req.return_metadata),
                next_token: next.map(|n| n.to_string()).unwrap_or_default(),
                segmented: true,
            }));
        }
        let batches = list_page(&dataset, &columns, offset, page as u64)
            .await
            .map_err(internal)?;
        let rows = batches.iter().map(|b| b.num_rows()).sum::<usize>();
        let next = offset + rows as u64;
        let next_token = if rows == page as usize && rows > 0 {
            next.to_string()
        } else {
            String::new()
        };
        Ok(Response::new(pb::ListVectorsResponse {
            vectors: rows_as_vectors(&batches, req.return_data, req.return_metadata),
            next_token,
            segmented: segments > 0,
        }))
    }

    async fn query_vectors(
        &self,
        request: Request<pb::QueryVectorsRequest>,
    ) -> Result<Response<pb::QueryVectorsResponse>, Status> {
        self.query(request, false).await
    }

    async fn query_indexed_vectors(
        &self,
        request: Request<pb::QueryVectorsRequest>,
    ) -> Result<Response<pb::QueryVectorsResponse>, Status> {
        self.query(request, true).await
    }

    async fn query_text_vectors(
        &self,
        request: Request<pb::QueryTextVectorsRequest>,
    ) -> Result<Response<pb::QueryTextVectorsResponse>, Status> {
        self.query_text(request.into_inner())
            .await
            .map(Response::new)
    }

    async fn metadata_keys(
        &self,
        request: Request<pb::MetadataKeysRequest>,
    ) -> Result<Response<pb::MetadataKeysResponse>, Status> {
        let table = request
            .into_inner()
            .table
            .ok_or_else(|| Status::invalid_argument("missing table"))?;
        let dataset = self.open_to_read(&table).await?;
        let _lease = self.leases.try_pin(&dataset).await.map_err(internal)?;
        Ok(Response::new(
            metadata_keys(&dataset).await.map_err(internal)?,
        ))
    }

    async fn update_metadata_key(
        &self,
        request: Request<pb::UpdateMetadataKeyRequest>,
    ) -> Result<Response<pb::MetadataKeysResponse>, Status> {
        let req = request.into_inner();
        let table = req
            .table
            .ok_or_else(|| Status::invalid_argument("missing table"))?;
        let mut dataset = self.open(&table).await?;
        let updated = if req.remove {
            metadata_index::request_removal(&mut dataset, &req.key).await
        } else {
            metadata_index::request(&mut dataset, &req.key).await
        };
        updated.map_err(|e| Status::failed_precondition(format!("{e:#}")))?;
        Ok(Response::new(
            metadata_keys(&dataset).await.map_err(internal)?,
        ))
    }

    async fn text_search_fields(
        &self,
        request: Request<pb::TextSearchFieldsRequest>,
    ) -> Result<Response<pb::TextSearchFieldsResponse>, Status> {
        let table = request
            .into_inner()
            .table
            .ok_or_else(|| Status::invalid_argument("missing table"))?;
        let dataset = self.open_to_read(&table).await?;
        Ok(Response::new(text_search_response(&dataset)))
    }

    async fn update_text_search_fields(
        &self,
        request: Request<pb::UpdateTextSearchFieldsRequest>,
    ) -> Result<Response<pb::TextSearchFieldsResponse>, Status> {
        let req = request.into_inner();
        let table = req
            .table
            .ok_or_else(|| Status::invalid_argument("missing table"))?;
        let mut dataset = self.open(&table).await?;
        let add: Vec<(String, String)> = req
            .add
            .iter()
            .map(|f| (f.key.clone(), f.language.clone()))
            .collect();
        text_index::update(&mut dataset, &add, &req.delete)
            .await
            .map_err(update_status)?;
        Ok(Response::new(text_search_response(&dataset)))
    }

    async fn filter_stats(
        &self,
        request: Request<pb::FilterStatsRequest>,
    ) -> Result<Response<pb::FilterStatsResponse>, Status> {
        let table = request
            .into_inner()
            .table
            .ok_or_else(|| Status::invalid_argument("missing table"))?;
        Ok(Response::new(
            self.filter_stats.snapshot(&table.id.join("/")),
        ))
    }
}

/// Keeps the hits from `offset` up to `size` of them (all when `size` is 0)
/// and returns how many there were and whether any remain after the kept.
pub(crate) fn page<T>(hits: &mut Vec<T>, offset: u32, size: u32) -> (usize, bool) {
    let total = hits.len();
    if size == 0 {
        return (total, false);
    }
    let start = (offset as usize).min(total);
    let end = start.saturating_add(size as usize).min(total);
    hits.truncate(end);
    hits.drain(..start);
    (total, end < total)
}

/// The metadata and vectors of `row_ids`, keyed by row key, in one read.
pub(crate) async fn hydrate(
    dataset: &Dataset,
    row_ids: &[u64],
    metadata: bool,
    data: bool,
) -> Result<(HashMap<String, Option<Struct>>, HashMap<String, Vec<f32>>), Status> {
    let mut metas = HashMap::new();
    let mut data_map = HashMap::new();
    if !(metadata || data) || row_ids.is_empty() {
        return Ok((metas, data_map));
    }
    let mut columns = vec![KEY_COLUMN];
    if metadata {
        columns.push(METADATA_COLUMN);
    }
    if data {
        columns.push(VECTOR_COLUMN);
    }
    let batch = dataset
        .take_rows(
            row_ids,
            ProjectionRequest::from_columns(columns, dataset.schema()),
        )
        .await
        .map_err(internal)?;
    let keys = batch
        .column_by_name(KEY_COLUMN)
        .and_then(|c| c.as_any().downcast_ref::<StringArray>());
    let meta_col = batch
        .column_by_name(METADATA_COLUMN)
        .and_then(|c| c.as_any().downcast_ref::<StringArray>());
    let data_col = batch
        .column_by_name(VECTOR_COLUMN)
        .and_then(|c| c.as_any().downcast_ref::<FixedSizeListArray>());
    if let Some(keys) = keys {
        for i in 0..batch.num_rows() {
            let key = keys.value(i).to_string();
            if let Some(meta_col) = meta_col {
                metas.insert(
                    key.clone(),
                    if meta_col.is_null(i) {
                        None
                    } else {
                        parse_struct(meta_col.value(i)).ok()
                    },
                );
            }
            if let Some(data_col) = data_col {
                data_map.insert(
                    key,
                    data_col
                        .value(i)
                        .as_any()
                        .downcast_ref::<Float32Array>()
                        .map(|a| a.values().to_vec())
                        .unwrap_or_default(),
                );
            }
        }
    }
    Ok((metas, data_map))
}

/// A page lease on `dataset`'s version for `seconds` when hits remain after
/// the page returned; empty otherwise.
pub(crate) async fn take_page_lease(
    dataset: &Dataset,
    seconds: u32,
    digest: &str,
    more: bool,
    leased: bool,
    deadline: Option<tokio::time::Instant>,
) -> Result<String, Status> {
    if seconds == 0 || !more {
        return Ok(String::new());
    }
    // A query that issues a token reads its version under a query lease,
    // which outlives the token by far.
    if !leased {
        return Err(Status::unavailable(
            "a paged query needs a version lease this storage identity cannot write",
        ));
    }
    let lease = maintenance::take_page_lease(dataset, Duration::from_secs(seconds.into()), digest)
        .await
        .map_err(|err| {
            if err.is::<PageLeaseError>() {
                invalid(err)
            } else {
                internal(err)
            }
        })?;
    let late = deadline.is_some_and(|at| tokio::time::Instant::now() >= at);
    if late || !live(&lease, std::time::SystemTime::now()) {
        // A response refused now never hands its lease out.
        let _ = dataset.tags().delete(&lease).await;
        return Err(Status::unavailable(
            "the page lease expired as it was taken; retry",
        ));
    }
    Ok(lease)
}

impl VectorServer {
    /// Opens `table` to read and pins the version, after checking the page
    /// lease a later page names: a live page lease keeps cleanup off its
    /// version.
    pub(crate) async fn read_leased(
        &self,
        table: &pb::Table,
        page_lease: &str,
        digest: &str,
    ) -> Result<(Dataset, Option<Arc<SharedLease>>), Status> {
        let dataset = self.open_to_read(table).await?;
        if !page_lease.is_empty() {
            maintenance::check_page_lease(&dataset, page_lease, digest)
                .await
                .map_err(|err| match err {
                    PageLeaseError::Invalid => Status::invalid_argument(err.to_string()),
                    PageLeaseError::Expired => Status::failed_precondition(err.to_string()),
                    PageLeaseError::Unavailable(_) => Status::unavailable(err.to_string()),
                })?;
        }
        // Lease the resolved version so maintenance cannot reclaim its files
        // while the query runs against it.
        let lease = match self.leases.try_pin(&dataset).await {
            Ok(lease) => lease,
            Err(err) => return Err(pin_status(&dataset, err, !page_lease.is_empty()).await),
        };
        Ok((dataset, lease))
    }

    async fn query(
        &self,
        request: Request<pb::QueryVectorsRequest>,
        indexed_only: bool,
    ) -> Result<Response<pb::QueryVectorsResponse>, Status> {
        let started = std::time::Instant::now();
        let req = request.into_inner();
        let (lease_seconds, page_lease, digest) = (
            req.page_lease_seconds,
            req.page_lease.clone(),
            req.request_digest.clone(),
        );
        within_deadline(
            lease_seconds,
            &page_lease,
            &digest,
            started,
            |deadline| self.query_within(req, indexed_only, started, deadline),
            |response: &Response<pb::QueryVectorsResponse>| response.get_ref().page_lease.as_str(),
        )
        .await
    }

    async fn query_within(
        &self,
        req: pb::QueryVectorsRequest,
        indexed_only: bool,
        started: std::time::Instant,
        deadline: Option<tokio::time::Instant>,
    ) -> Result<Response<pb::QueryVectorsResponse>, Status> {
        let table = req
            .table
            .ok_or_else(|| Status::invalid_argument("missing table"))?;
        let (dataset, query_lease) = self
            .read_leased(&table, &req.page_lease, &req.request_digest)
            .await?;
        let paged = req.page_size > 0 || !req.page_lease.is_empty() || req.page_lease_seconds > 0;
        let nprobes = paged_probes(&dataset, paged).await?;
        let resolved = VectorTable::resolve(&dataset, None, Some(KEY_COLUMN)).map_err(invalid)?;
        let filter_keys = if req.filter.is_empty() {
            Default::default()
        } else {
            indexed_filter::filter_keys(&dataset, &req.filter).unwrap_or_default()
        };
        if req.query_vector.len() != resolved.dimension {
            return Err(Status::invalid_argument(format!(
                "query vector carries {} floats, the index dimension is {}",
                req.query_vector.len(),
                resolved.dimension
            )));
        }
        if req.top_k == 0 {
            return Err(Status::invalid_argument("top_k must be positive"));
        }
        let distance = index::distance_metric(&dataset, VECTOR_COLUMN);
        let cut = req.top_k as usize;
        let mut query = Query {
            vector: req.query_vector,
            // Rows past the cut, so a tie running across it is cut by key;
            // only a fetch short of the cut itself falls back to exact scoring.
            // A post-filter applies to the top_k ranked rows, so it fetches
            // exactly those.
            k: if req.postfilter {
                cut
            } else {
                cut.saturating_add(cut.min(TIE_MARGIN))
            },
            filter: if req.filter.is_empty() {
                None
            } else {
                Some(req.filter)
            },
            postfilter: req.postfilter,
            distance,
            nprobes,
            index_segments: None,
            fragments: None,
            exact_match_limit: self.exact_match_limit,
        };
        let (mut hits, excluded) = loop {
            let (mut hits, excluded) = if indexed_only {
                query::indexed_only(
                    &dataset,
                    &resolved,
                    &Query {
                        k: if paged { query.k } else { cut },
                        ..query.clone()
                    },
                )
                .await
                .map_err(|err| {
                    if err.is::<query::IndexedOnlyError>() {
                        invalid(err)
                    } else {
                        internal(err)
                    }
                })?
            } else {
                (
                    query::ann_with_scope(&dataset, &resolved, &query, None, cut)
                        .await
                        .map_err(internal)?,
                    0,
                )
            };
            // Ties go by key, so every page of a query re-run at one version
            // sees one order.
            hits.sort_by(|a, b| {
                a.distance
                    .total_cmp(&b.distance)
                    .then_with(|| a.key.cmp(&b.key))
            });
            // A paged query widens its fetch until the run of equal distances
            // at the cut ends inside it, so the cut falls by key alike on
            // every page.
            // Only a paged query searches again, since its pages must agree;
            // an unpaged one keeps its single search.
            if !paged || query.postfilter || !ties_past_fetch(&hits, cut, query.k) {
                break (hits, excluded);
            }
            // The last widening fetches a row past the cap: a tie still
            // running past it is wider than the cap, and Lance kept an
            // arbitrary part of it, so no page order would hold.
            if query.k > self.max_tie_fetch {
                return Err(Status::invalid_argument(format!(
                    "more than {} vectors tie at the page cut; query with a smaller topK",
                    self.max_tie_fetch
                )));
            }
            query.k = query
                .k
                .saturating_mul(2)
                .min(self.max_tie_fetch.saturating_add(1));
        };
        hits.truncate(cut);
        let (total_hits, more) = page(&mut hits, req.page_offset, req.page_size);
        let row_ids: Vec<u64> = hits.iter().map(|h| h.row_id).collect();
        let (mut metas, mut data_map) =
            hydrate(&dataset, &row_ids, req.return_metadata, req.return_data).await?;
        let mut vectors = Vec::with_capacity(hits.len());
        for hit in &hits {
            vectors.push(pb::QueryResult {
                key: hit.key.clone(),
                distance: if req.return_distance {
                    hit.distance
                } else {
                    0.0
                },
                metadata: metas.remove(&hit.key).flatten(),
                data: data_map.remove(&hit.key).unwrap_or_default(),
            });
        }
        let page_lease = take_page_lease(
            &dataset,
            req.page_lease_seconds,
            &req.request_digest,
            more,
            query_lease.is_some(),
            deadline,
        )
        .await?;
        let index = table.id.join("/");
        self.filter_stats
            .record(&index, table_id(&dataset), &filter_keys, started.elapsed());
        let mut response = Response::new(pb::QueryVectorsResponse {
            vectors,
            version: dataset.version().version,
            page_lease,
            total_hits: total_hits as u32,
        });
        if indexed_only {
            response.metadata_mut().insert(
                "x-seaweedfs-vector-search-mode",
                "indexed-only".parse().unwrap(),
            );
            response.metadata_mut().insert(
                "x-seaweedfs-vector-excluded-fragments",
                excluded.to_string().parse().unwrap(),
            );
        }
        Ok(response)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn batch_of_rejects_a_ragged_vector() {
        let vectors = vec![
            pb::Vector {
                key: "a".to_string(),
                data: vec![1.0, 2.0],
                metadata: None,
            },
            pb::Vector {
                key: "b".to_string(),
                data: vec![1.0; 4],
                metadata: None,
            },
        ];
        let schema = schema_for(4, pb::DistanceMetric::L2, &[]);
        assert!(batch_of(&vectors, 4, schema).is_err());
    }

    #[test]
    fn batch_of_rejects_a_repeated_key() {
        let schema = schema_for(4, pb::DistanceMetric::L2, &[]);
        let vectors = vec![
            pb::Vector {
                key: "a".to_string(),
                data: vec![1.0; 4],
                metadata: None,
            },
            pb::Vector {
                key: "a".to_string(),
                data: vec![2.0; 4],
                metadata: None,
            },
        ];
        assert!(batch_of(&vectors, 4, schema).is_err());
    }

    fn vectors(keys: std::ops::Range<usize>) -> Vec<pb::Vector> {
        keys.map(|i| pb::Vector {
            key: format!("k{i:03}"),
            data: vec![i as f32, 1.0],
            metadata: (i % 3 != 0)
                .then(|| parse_struct(&format!(r#"{{"n":{i},"tag":"t{}"}}"#, i % 2)).unwrap()),
        })
        .collect()
    }

    /// One fragment per range, then the given keys deleted.
    async fn fragmented(
        dir: &tempfile::TempDir,
        ranges: &[std::ops::Range<usize>],
        deleted: &[String],
    ) -> Dataset {
        let uri = dir.path().to_str().unwrap();
        let schema = schema_for(2, pb::DistanceMetric::L2, &[]);
        let mut dataset: Option<Dataset> = None;
        for range in ranges {
            let batch = batch_of(&vectors(range.clone()), 2, schema.clone()).unwrap();
            let reader = arrow_array::RecordBatchIterator::new(vec![Ok(batch)], schema.clone());
            dataset = Some(match dataset {
                None => Dataset::write(reader, uri, None).await.unwrap(),
                Some(mut d) => {
                    d.append(reader, None).await.unwrap();
                    d
                }
            });
        }
        let mut dataset = dataset.unwrap();
        if !deleted.is_empty() {
            dataset.delete(&key_list(deleted)).await.unwrap();
        }
        dataset
    }

    fn keys_of(batches: &[RecordBatch]) -> Vec<String> {
        rows_as_vectors(batches, false, false)
            .into_iter()
            .map(|v| v.key)
            .collect()
    }

    /// Every page names only its fragments yet matches the same window of
    /// the full scan, across deletions and a fully deleted fragment.
    #[tokio::test]
    async fn list_page_matches_a_full_scan() {
        let dir = tempfile::tempdir().unwrap();
        let deleted: Vec<String> = ["k001", "k004", "k005", "k006", "k007", "k010"]
            .map(String::from)
            .to_vec();
        let dataset = fragmented(&dir, &[0..4, 4..8, 8..12, 12..13], &deleted).await;
        let columns = vec![KEY_COLUMN.to_string()];
        let all = keys_of(
            &dataset
                .scan()
                .project(&columns)
                .unwrap()
                .try_into_stream()
                .await
                .unwrap()
                .try_collect::<Vec<_>>()
                .await
                .unwrap(),
        );
        assert_eq!(all.len(), 7);
        let total = all.len() as u64;
        assert!(page_fragments(&dataset, 0, total).is_some());
        for offset in 0..=total + 1 {
            for rows in [1, 2, 3, 5, total + 2] {
                let got = keys_of(&list_page(&dataset, &columns, offset, rows).await.unwrap());
                let end = (offset + rows).min(total) as usize;
                let want = &all[(offset.min(total) as usize)..end];
                assert_eq!(got, want, "offset {offset} rows {rows}");
            }
        }
    }

    /// Following a segment's tokens yields exactly the rows at its positions,
    /// in order, and the segments together cover every row once.
    #[tokio::test]
    async fn list_segment_strides_the_listing() {
        let dir = tempfile::tempdir().unwrap();
        let deleted: Vec<String> = ["k002", "k009"].map(String::from).to_vec();
        let dataset = fragmented(&dir, &[0..5, 5..12, 12..13, 13..20], &deleted).await;
        let all = keys_of(
            &list_page(&dataset, &[KEY_COLUMN.to_string()], 0, 100)
                .await
                .unwrap(),
        );
        let with_data = projection(true, true);
        let rows = rows_as_vectors(
            &list_page(&dataset, &with_data, 0, 100).await.unwrap(),
            true,
            true,
        );
        assert!(rows.iter().any(|v| v.metadata.is_some()));
        for count in [2u64, 3, 4, 16] {
            for page in [1u64, 2, 3, 7] {
                let mut seen = Vec::new();
                for index in 0..count {
                    let (mut got, mut offset) = (Vec::new(), Some(0));
                    while let Some(from) = offset {
                        let (batches, next) =
                            list_segment(&dataset, &with_data, from, page, count, index)
                                .await
                                .unwrap();
                        for v in rows_as_vectors(&batches, true, true) {
                            let want = rows.iter().find(|r| r.key == v.key).unwrap();
                            assert_eq!(&v, want);
                            got.push(v.key);
                        }
                        assert!(next.is_none() || next > Some(from));
                        offset = next;
                    }
                    let want: Vec<String> = all
                        .iter()
                        .skip(index as usize)
                        .step_by(count as usize)
                        .cloned()
                        .collect();
                    assert_eq!(got, want, "count {count} index {index} page {page}");
                    seen.extend(got);
                }
                seen.sort();
                assert_eq!(seen.len(), all.len());
                let mut sorted = all.clone();
                sorted.sort();
                assert_eq!(seen, sorted);
            }
        }
        // Keys alone come from the stride scan, and a page ending on the
        // last row carries no token.
        let (batches, next) = list_segment(&dataset, &[KEY_COLUMN.to_string()], 0, 9, 2, 1)
            .await
            .unwrap();
        let odd: Vec<String> = all.iter().skip(1).step_by(2).cloned().collect();
        assert_eq!(keys_of(&batches), odd);
        assert_eq!(next, None);
    }

    /// A location that is not the index's own is refused before anything is
    /// opened or removed.
    #[tokio::test]
    async fn drop_index_refuses_a_location_outside_the_table() {
        let server = VectorServer::new();
        for location in [
            "s3://bkt/vector",
            "s3://bkt/vector/prod",
            "s3://other/vector/x",
        ] {
            let request = pb::DropIndexRequest {
                table: Some(pb::Table {
                    id: vec!["bkt".into(), "vector".into(), "x".into()],
                    location: location.into(),
                    ..Default::default()
                }),
            };
            let err = server
                .drop_index(Request::new(request))
                .await
                .expect_err(location);
            assert_eq!(err.code(), tonic::Code::PermissionDenied, "{location}");
        }
    }

    /// A table of an SSE-S3 bucket is refused before Lance opens it when the
    /// storage holds no key.
    #[test]
    fn an_sse_s3_table_needs_the_key() {
        assert!(sse_s3_ready(false, Some(false)).is_ok());
        assert!(sse_s3_ready(true, Some(true)).is_ok());
        assert!(
            sse_s3_ready(true, None).is_ok(),
            "in-process stores need no key"
        );
        let err = sse_s3_ready(true, Some(false)).unwrap_err();
        assert_eq!(err.code(), tonic::Code::FailedPrecondition);
        assert!(err.message().contains("s3.sse.kek or s3.sse.key"));
    }

    /// Only a vector index at its colocated path is taken from the request.
    #[test]
    fn resolved_takes_only_a_colocated_vector_index() {
        let table = |id: &[&str], location: &str| pb::Table {
            id: id.iter().map(|s| s.to_string()).collect(),
            location: location.into(),
            ..Default::default()
        };
        let s3 = &["s3"];
        let index = ["bkt", "vector", "x"];
        for location in ["s3://bkt/vector/x", "s3://bkt/vector/x/"] {
            let description = resolved(&table(&index, location), s3).expect(location);
            assert_eq!(description.location, "s3://bkt/vector/x");
            assert_eq!(
                description
                    .storage_options
                    .get("aws_skip_signature")
                    .map(String::as_str),
                Some("true")
            );
        }
        assert!(resolved(&table(&index, ""), s3).is_none());
        assert!(resolved(&table(&index, "s3://other/vector/x"), s3).is_none());
        assert!(resolved(&table(&index, "s3://bkt/vector/y"), s3).is_none());
        assert!(resolved(&table(&index, "file://bkt/vector/x"), s3).is_none());
        assert!(resolved(&table(&index, "memory://bkt/vector/x"), &["s3", "memory"]).is_some());
        assert!(resolved(&table(&["bkt", "ns", "x"], "s3://bkt/ns/x"), s3).is_none());
        assert!(resolved(&table(&["bkt", "vector", ".."], "s3://bkt/vector/.."), s3).is_none());
        assert!(resolved(&table(&["bkt", "vector", "a/b"], "s3://bkt/vector/a/b"), s3).is_none());
        assert!(resolved(&table(&["bkt", "x"], "s3://bkt/x"), s3).is_none());
    }

    /// A request names the table's location or is refused.
    #[tokio::test]
    async fn a_table_without_its_location_is_refused() {
        let server = VectorServer::new();
        for (location, code) in [
            ("", tonic::Code::InvalidArgument),
            ("s3://other/vector/x", tonic::Code::PermissionDenied),
        ] {
            let err = server
                .get_vectors(Request::new(pb::GetVectorsRequest {
                    table: Some(pb::Table {
                        id: vec!["bkt".into(), "vector".into(), "x".into()],
                        location: location.into(),
                        ..Default::default()
                    }),
                    keys: vec!["k001".into()],
                    ..Default::default()
                }))
                .await
                .expect_err(location);
            assert_eq!(err.code(), code, "{location}");
        }
    }
}
