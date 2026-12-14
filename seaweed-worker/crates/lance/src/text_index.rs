//! Metadata keys an S3 Vectors index searches as text.
//!
//! Each searchable key is a hidden `_ts_<n>` column of `List<Utf8>`, derived
//! from the `metadata` JSON like an indexed metadata key's column, with an
//! inverted index named [`index_name`]. The field metadata names the key, its
//! language and its state; requests to add a key live in the schema metadata
//! until the worker adds its column. A `ready` key is ACTIVE; a requested or
//! `building` one is BUILDING; an `off` one is being removed.

use std::collections::{HashMap, HashSet};

use anyhow::{Result, bail};
use arrow_schema::{Field, Schema};
use lance::Dataset;
use lance::dataset::transaction::UpdateMapEntry;
use lance_index::IndexType;
use lance_index::scalar::InvertedIndexParams;

use crate::metadata_index::{self, Folded, Kind, State};

pub const COLUMN_PREFIX: &str = "_ts_";
pub const KEY_FIELD_META: &str = "weed:text_field";
pub const STATE_FIELD_META: &str = "weed:text_field_state";
pub const LANGUAGE_FIELD_META: &str = "weed:text_field_language";
pub const REQUEST_SCHEMA_META_PREFIX: &str = "weed:text_field_request:";
/// Schema metadata every [`update`] rewrites, with the version it read, so
/// two concurrent updates conflict and the later one checks its change again.
pub const UPDATE_SCHEMA_META: &str = "weed:text_field_update";
/// Attempts [`update`] makes against concurrent schema metadata commits.
const UPDATE_ATTEMPTS: usize = 8;
pub const MAX_FIELDS: usize = 10;
/// The analyzer languages accepted; "" is the standard analyzer.
pub const LANGUAGES: [&str; 7] = ["en", "fr", "es", "pt", "it", "de", "nl"];

pub const TEXT_FIELDS: Kind = Kind {
    prefix: COLUMN_PREFIX,
    key_meta: KEY_FIELD_META,
    state_meta: STATE_FIELD_META,
    request_prefix: REQUEST_SCHEMA_META_PREFIX,
    max: MAX_FIELDS,
    noun: "text-search fields",
};

/// The request value for the standard analyzer, which has no language.
const STANDARD: &str = "standard";

pub const ACTIVE: &str = "ACTIVE";
pub const BUILDING: &str = "BUILDING";

/// One searchable key: requested (no column yet) or with its column.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TextField {
    pub key: String,
    pub language: String,
    /// None while only requested.
    pub column: Option<String>,
    pub state: Option<State>,
}

impl TextField {
    /// The AWS status, or None for a key being removed.
    pub fn status(&self) -> Option<&'static str> {
        match (&self.column, self.state) {
            (None, _) | (Some(_), Some(State::Building)) => Some(BUILDING),
            (Some(_), Some(State::Ready)) => Some(ACTIVE),
            _ => None,
        }
    }
}

/// The name of the inverted index on `column`.
pub fn index_name(column: &str) -> String {
    metadata_index::index_name(column)
}

/// The analyzer language Lance names a language code by.
fn lance_language(code: &str) -> Option<&'static str> {
    Some(match code {
        "en" => "English",
        "fr" => "French",
        "es" => "Spanish",
        "pt" => "Portuguese",
        "it" => "Italian",
        "de" => "German",
        "nl" => "Dutch",
        _ => return None,
    })
}

/// The inverted index parameters of a field analyzed in `language`: Lance's
/// simple tokenizer, lowercased, keeping tokens of up to 255 bytes (Lance's
/// limit is exclusive), with the language's stemming and stop words, or
/// neither for the standard analyzer. Queries tokenize with the same.
pub fn index_params(language: &str) -> Result<InvertedIndexParams> {
    let params = InvertedIndexParams::default()
        .base_tokenizer("simple".to_string())
        .lower_case(true)
        .ascii_folding(false)
        .with_position(false)
        .max_token_length(Some(256));
    if language.is_empty() {
        return Ok(params.stem(false).remove_stop_words(false));
    }
    let Some(name) = lance_language(language) else {
        bail!("unknown language {language}");
    };
    Ok(params.language(name)?.stem(true).remove_stop_words(true))
}

/// The language `column`'s field records.
pub fn language_of(dataset: &Dataset, column: &str) -> String {
    dataset
        .schema()
        .field(column)
        .and_then(|f| f.metadata.get(LANGUAGE_FIELD_META).cloned())
        .unwrap_or_default()
}

/// Segments under half of `segment_rows` a field may hold before the next
/// pass builds them again as fewer, larger ones.
pub const MAX_SMALL_SEGMENTS: usize = 8;

/// Indexes the fragments of `column` no segment covers, once they hold at
/// least `min_unindexed_rows` (any number on the first build): each run of
/// up to `segment_rows` rows becomes a new segment, leaving the segments
/// already built as they are, until [`MAX_SMALL_SEGMENTS`] are under half of
/// `segment_rows`; then they are built again with the new fragments, when
/// that at least halves them.
pub async fn index_fragments(
    dataset: &mut Dataset,
    column: &str,
    segment_rows: u64,
    min_unindexed_rows: u64,
) -> Result<Folded> {
    let existing = metadata_index::segments(dataset, column).await?;
    let pending = metadata_index::unindexed(dataset, &existing);
    let rows: u64 = pending.iter().map(|(_, r)| r).sum();
    if pending.is_empty() || (!existing.is_empty() && rows < min_unindexed_rows) {
        return Ok(Folded::Deferred);
    }
    let backlog = metadata_index::chunks(pending, segment_rows);
    // Rebuilt together, segments under half full come out over half full
    // but the last, so a row is rebuilt a bounded number of times.
    let small: Vec<_> = existing
        .iter()
        .filter(|s| s.rows * 2 < segment_rows)
        .collect();
    let mut rebuilt = Vec::new();
    let mut replacing: Vec<uuid::Uuid> = Vec::new();
    if small.len() >= MAX_SMALL_SEGMENTS {
        let live: HashMap<u32, u64> = dataset
            .fragments()
            .iter()
            .map(|f| (f.id as u32, f.num_rows().unwrap_or(0) as u64))
            .collect();
        let own: Vec<(u32, u64)> = small
            .iter()
            .flat_map(|segment| segment.fragments.iter().map(|f| (f, live[&f])))
            .collect();
        // Rebuild the small segments only when that at least halves them.
        let merged = metadata_index::chunks(own, segment_rows);
        if merged.len() * 2 <= small.len() {
            rebuilt = merged;
            replacing = small.iter().map(|s| s.uuid).collect();
        }
    }
    let params = index_params(&language_of(dataset, column))?;
    let mut count =
        metadata_index::build_segments(dataset, column, IndexType::Inverted, &params, backlog, &[])
            .await?;
    if !replacing.is_empty() {
        count += metadata_index::build_segments(
            dataset,
            column,
            IndexType::Inverted,
            &params,
            rebuilt,
            &replacing,
        )
        .await?;
    }
    Ok(if existing.is_empty() {
        Folded::Built(count)
    } else if !replacing.is_empty() {
        Folded::Head
    } else {
        Folded::NewSegment
    })
}

/// The field metadata a requested key's column records besides its key and
/// state: the language its request named.
pub fn column_meta(request: &str) -> Vec<(&'static str, String)> {
    let language = if request == STANDARD { "" } else { request };
    vec![(LANGUAGE_FIELD_META, language.to_string())]
}

/// The field of the column holding `key`, analyzed in `language`.
pub fn field(column: &str, key: &str, language: &str, state: State) -> Field {
    let mut field = metadata_index::field_in(&TEXT_FIELDS, column, key, state);
    field
        .metadata_mut()
        .insert(LANGUAGE_FIELD_META.to_string(), language.to_string());
    field
}

/// The text fields of `schema` with columns, in schema order.
pub fn columns(schema: &Schema) -> Vec<TextField> {
    metadata_index::columns_in(&TEXT_FIELDS, schema)
        .into_iter()
        .map(|k| TextField {
            language: schema
                .field_with_name(&k.column)
                .ok()
                .and_then(|f| f.metadata().get(LANGUAGE_FIELD_META).cloned())
                .unwrap_or_default(),
            key: k.key,
            column: Some(k.column),
            state: k.state,
        })
        .collect()
}

/// Every text field of `dataset`: requested ones first, then those with
/// columns, including ones being removed.
pub fn fields_of(dataset: &Dataset) -> Vec<TextField> {
    let mut fields: Vec<TextField> = metadata_index::requests_in(&TEXT_FIELDS, dataset)
        .into_iter()
        .map(|(key, language)| TextField {
            key,
            language: if language == STANDARD {
                String::new()
            } else {
                language
            },
            column: None,
            state: None,
        })
        .collect();
    fields.extend(columns(&Schema::from(dataset.schema())));
    fields
}

/// Checks a language code.
pub fn check_language(language: &str) -> Result<(), UpdateError> {
    if language.is_empty() || LANGUAGES.contains(&language) {
        return Ok(());
    }
    Err(UpdateError::Invalid(match language {
        "zh" | "ja" | "ko" => format!("language {language} is not supported yet"),
        _ => format!("unknown language {language}"),
    }))
}

/// Why [`update`] refused a change.
#[derive(Debug, PartialEq, Eq)]
pub enum UpdateError {
    Invalid(String),
    /// A field is still building or being removed.
    Busy(String),
}

impl std::fmt::Display for UpdateError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Invalid(m) | Self::Busy(m) => f.write_str(m),
        }
    }
}

impl std::error::Error for UpdateError {}

/// Checks `add` (key, language) and `delete` against `current` as one
/// change.
pub fn check_update(
    current: &[TextField],
    add: &[(String, String)],
    delete: &[String],
) -> Result<(), UpdateError> {
    let invalid = |m: String| Err(UpdateError::Invalid(m));
    if add.is_empty() == delete.is_empty() {
        return invalid("give either fields to add or fields to delete".into());
    }
    if let Some(busy) = current.iter().find(|f| f.status() != Some(ACTIVE)) {
        return Err(UpdateError::Busy(match busy.status() {
            Some(_) => format!("text-search field {} is still building", busy.key),
            None => format!("text-search field {} is still being removed", busy.key),
        }));
    }
    let mut seen = HashSet::new();
    for key in add.iter().map(|(k, _)| k).chain(delete) {
        if key.is_empty() || key.chars().count() > 63 {
            return invalid(format!("metadata key {key:?} must be 1 to 63 characters"));
        }
        if !seen.insert(key) {
            return invalid(format!("metadata key {key} is given more than once"));
        }
    }
    for (key, language) in add {
        if current.iter().any(|f| &f.key == key) {
            return invalid(format!("{key} is already a text-search field"));
        }
        check_language(language)?;
    }
    if let Some(key) = delete
        .iter()
        .find(|k| !current.iter().any(|f| &f.key == *k))
    {
        return invalid(format!("{key} is not a text-search field"));
    }
    if current.len() + add.len() > MAX_FIELDS {
        return invalid(format!(
            "an index has at most {MAX_FIELDS} text-search fields"
        ));
    }
    Ok(())
}

/// Adds or deletes text fields as one checked change, in one commit: an
/// added key is requested for the worker to build, a deleted one goes off at
/// once. A concurrent schema metadata commit makes it check again on the
/// latest version.
pub async fn update(
    dataset: &mut Dataset,
    add: &[(String, String)],
    delete: &[String],
) -> Result<()> {
    // Fields a sort's overwrite dropped take their slots back first, so a
    // change cannot claim them.
    crate::jobs::sort::recover_text_fields(dataset).await?;
    apply(dataset, add, delete).await
}

/// [`update`] without first applying a sort's pending record.
pub(crate) async fn apply(
    dataset: &mut Dataset,
    add: &[(String, String)],
    delete: &[String],
) -> Result<()> {
    for attempt in 1.. {
        match update_once(dataset, add, delete).await {
            Err(err) if attempt < UPDATE_ATTEMPTS && conflicted(&err) => {
                dataset.checkout_latest().await?;
            }
            result => return result,
        }
    }
    unreachable!()
}

fn conflicted(err: &anyhow::Error) -> bool {
    err.chain().any(|cause| {
        matches!(
            cause.downcast_ref::<lance::Error>(),
            Some(
                lance::Error::IncompatibleTransaction { .. }
                    | lance::Error::CommitConflict { .. }
                    | lance::Error::RetryableCommitConflict { .. }
            )
        )
    })
}

async fn update_once(
    dataset: &mut Dataset,
    add: &[(String, String)],
    delete: &[String],
) -> Result<()> {
    // An add that stopped before setting again what it overwrote may hide a
    // request or state this change has to see.
    for added in metadata_index::derived_keys(&Schema::from(dataset.schema())) {
        metadata_index::recover_add(dataset, &added).await?;
    }
    let current = fields_of(dataset);
    check_update(&current, add, delete)?;
    let mut schema_updates = vec![metadata_index::map_entry(
        UPDATE_SCHEMA_META,
        Some(&dataset.version().version.to_string()),
    )];
    for (key, language) in add {
        let value = if language.is_empty() {
            STANDARD
        } else {
            language
        };
        schema_updates.push(metadata_index::map_entry(
            &format!("{REQUEST_SCHEMA_META_PREFIX}{key}"),
            Some(value),
        ));
    }
    let mut field_updates: HashMap<i32, Vec<UpdateMapEntry>> = HashMap::new();
    for key in delete {
        let request = format!("{REQUEST_SCHEMA_META_PREFIX}{key}");
        if dataset.schema().metadata.contains_key(&request) {
            schema_updates.push(metadata_index::map_entry(&request, None));
        }
        let column = current
            .iter()
            .find(|f| &f.key == key)
            .and_then(|f| f.column.as_deref())
            .and_then(|c| dataset.schema().field(c))
            .ok_or_else(|| anyhow::anyhow!("{key} has no column"))?;
        field_updates
            .entry(column.id)
            .or_default()
            .push(metadata_index::map_entry(
                STATE_FIELD_META,
                Some(State::Off.as_str()),
            ));
    }
    metadata_index::commit_metadata(dataset, schema_updates, field_updates).await
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::metadata_index::tests::lifecycle::table;

    fn pair(key: &str, language: &str) -> (String, String) {
        (key.to_string(), language.to_string())
    }

    fn active(key: &str) -> TextField {
        TextField {
            key: key.into(),
            language: String::new(),
            column: Some(format!("{COLUMN_PREFIX}{key}")),
            state: Some(State::Ready),
        }
    }

    #[test]
    fn index_params_follow_the_language() {
        assert!(index_params("").is_ok());
        for language in LANGUAGES {
            assert!(index_params(language).is_ok(), "{language}");
        }
        assert!(index_params("zh").is_err());
    }

    #[test]
    fn an_update_is_checked_as_one_change() {
        let current = vec![active("title")];
        let invalid = |r: Result<(), UpdateError>| matches!(r, Err(UpdateError::Invalid(_)));
        assert!(check_update(&current, &[pair("body", "en")], &[]).is_ok());
        assert!(check_update(&current, &[], &["title".into()]).is_ok());
        assert!(invalid(check_update(&current, &[], &[])));
        assert!(invalid(check_update(
            &current,
            &[pair("a", "")],
            &["title".into()]
        )));
        assert!(invalid(check_update(&current, &[pair("title", "")], &[])));
        assert!(invalid(check_update(&current, &[], &["body".into()])));
        assert!(invalid(check_update(
            &current,
            &[pair("a", ""), pair("a", "en")],
            &[]
        )));
        assert!(invalid(check_update(&current, &[pair("", "")], &[])));
        assert!(invalid(check_update(
            &current,
            &[pair(&"k".repeat(64), "")],
            &[]
        )));
        assert!(check_update(&current, &[pair(&"é".repeat(63), "")], &[]).is_ok());
        assert!(invalid(check_update(&current, &[pair("a", "xx")], &[])));
        assert_eq!(
            check_update(&current, &[pair("a", "ja")], &[]),
            Err(UpdateError::Invalid(
                "language ja is not supported yet".into()
            ))
        );
        let ten: Vec<_> = (0..10).map(|i| pair(&format!("k{i}"), "")).collect();
        assert!(invalid(check_update(&current, &ten, &[])));
        assert!(check_update(&[], &ten, &[]).is_ok());

        let mut building = active("title");
        building.state = Some(State::Building);
        assert!(matches!(
            check_update(&[building], &[pair("a", "")], &[]),
            Err(UpdateError::Busy(_))
        ));
        let requested = TextField {
            column: None,
            state: None,
            ..active("title")
        };
        assert!(matches!(
            check_update(&[requested], &[], &["title".into()]),
            Err(UpdateError::Busy(_))
        ));
        let mut off = active("title");
        off.state = Some(State::Off);
        assert!(matches!(
            check_update(&[off], &[pair("title", "")], &[]),
            Err(UpdateError::Busy(_))
        ));
    }

    #[tokio::test]
    async fn concurrent_updates_check_each_other() {
        let dir = tempfile::tempdir().unwrap();
        let mut first = table(&dir, 2).await;
        let mut second = first.clone();
        let six = |prefix: &str| {
            (0..6)
                .map(|i| pair(&format!("{prefix}{i}"), ""))
                .collect::<Vec<_>>()
        };
        update(&mut first, &six("a"), &[]).await.unwrap();
        let err = update(&mut second, &six("b"), &[]).await.unwrap_err();
        assert!(matches!(
            err.downcast_ref::<UpdateError>(),
            Some(UpdateError::Busy(_))
        ));
        second.checkout_latest().await.unwrap();
        assert_eq!(fields_of(&second).len(), 6);
    }

    #[tokio::test]
    async fn a_delete_racing_an_add_checks_again() {
        let dir = tempfile::tempdir().unwrap();
        let mut dataset = table(&dir, 2).await;
        let title = metadata_index::add_column_in(
            &TEXT_FIELDS,
            &mut dataset,
            "title",
            &[(LANGUAGE_FIELD_META, "")],
        )
        .await
        .unwrap();
        metadata_index::set_state(&mut dataset, &title.column, State::Ready)
            .await
            .unwrap();
        let mut stale = dataset.clone();
        update(&mut dataset, &[pair("body", "")], &[])
            .await
            .unwrap();
        let err = update(&mut stale, &[], &["title".into()])
            .await
            .unwrap_err();
        assert!(matches!(
            err.downcast_ref::<UpdateError>(),
            Some(UpdateError::Busy(_))
        ));
        stale.checkout_latest().await.unwrap();
        assert_eq!(
            fields_of(&stale)
                .iter()
                .map(|f| (f.key.as_str(), f.status()))
                .collect::<Vec<_>>(),
            [("body", Some(BUILDING)), ("title", Some(ACTIVE))]
        );
    }

    #[tokio::test]
    async fn requests_live_beside_metadata_keys_and_survive_their_adds() {
        let dir = tempfile::tempdir().unwrap();
        let mut dataset = table(&dir, 2).await;
        let before = dataset.version().version;
        update(&mut dataset, &[pair("title", "en"), pair("body", "")], &[])
            .await
            .unwrap();
        assert_eq!(dataset.version().version, before + 1);
        let fields = fields_of(&dataset);
        assert_eq!(
            fields
                .iter()
                .map(|f| (f.key.as_str(), f.language.as_str(), f.status()))
                .collect::<Vec<_>>(),
            [
                ("body", "", Some(BUILDING)),
                ("title", "en", Some(BUILDING))
            ]
        );
        assert!(metadata_index::requests(&dataset).is_empty());
        assert!(matches!(
            update(&mut dataset, &[pair("x", "")], &[])
                .await
                .unwrap_err()
                .downcast_ref::<UpdateError>(),
            Some(UpdateError::Busy(_))
        ));

        // A metadata key's column add commits the schema it read, then sets
        // the text requests it overwrote again.
        metadata_index::add_column(&mut dataset, "author")
            .await
            .unwrap();
        assert_eq!(fields_of(&dataset).len(), 2);

        let title = metadata_index::add_column_in(
            &TEXT_FIELDS,
            &mut dataset,
            "title",
            &[(LANGUAGE_FIELD_META, "en")],
        )
        .await
        .unwrap();
        assert!(title.column.starts_with(COLUMN_PREFIX));
        assert_eq!(metadata_index::keys_of(&dataset).len(), 1);
        let fields = fields_of(&dataset);
        assert_eq!(fields.len(), 2);
        let built = fields.iter().find(|f| f.key == "title").unwrap();
        assert_eq!(
            (built.language.as_str(), built.status()),
            ("en", Some(BUILDING))
        );

        metadata_index::set_state(&mut dataset, &title.column, State::Ready)
            .await
            .unwrap();
        metadata_index::request_removal_in(&TEXT_FIELDS, &mut dataset, "body")
            .await
            .unwrap();
        let fields = fields_of(&dataset);
        assert_eq!(fields.len(), 1);
        assert_eq!(fields[0].status(), Some(ACTIVE));

        let before = dataset.version().version;
        update(&mut dataset, &[], &["title".into()]).await.unwrap();
        assert_eq!(dataset.version().version, before + 1);
        assert_eq!(fields_of(&dataset)[0].status(), None);
        metadata_index::remove_column(&mut dataset, &title.column)
            .await
            .unwrap();
        assert!(fields_of(&dataset).is_empty());
        assert_eq!(metadata_index::keys_of(&dataset).len(), 1);
    }
}
