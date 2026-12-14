//! How Lance 10 full-text search behaves where hybrid search depends on it.
//! Each test pins one behavior, so a Lance upgrade that changes it fails here.

use std::collections::HashMap;
use std::sync::Arc;

use arrow_array::builder::{ListBuilder, StringBuilder};
use arrow_array::{Array, Float32Array, RecordBatch, RecordBatchIterator, StringArray};
use arrow_schema::{DataType, Field, Schema};
use lance::Dataset;
use lance::dataset::optimize::{CompactionOptions, compact_files};
use lance::dataset::{MergeInsertBuilder, WhenMatched, WhenNotMatched, WriteParams};
use lance::index::DatasetIndexExt;
use lance_index::IndexType;
use lance_index::optimize::OptimizeOptions;
use lance_index::scalar::{FullTextSearchQuery, InvertedIndexParams};

const K1: f32 = 1.2;
const B: f32 = 0.75;
const QUERY: &str = "controller reset";
const NORTH: &str = r#"json_extract(`metadata`, '$["tenant"]') = '"north"'"#;

type Hits = Vec<(String, f32)>;

#[derive(Clone, Copy)]
struct Doc {
    key: &'static str,
    tenant: &'static str,
    title: Option<&'static str>,
    body: Option<&'static str>,
}

const fn doc(
    key: &'static str,
    tenant: &'static str,
    title: Option<&'static str>,
    body: Option<&'static str>,
) -> Doc {
    Doc {
        key,
        tenant,
        title,
        body,
    }
}

const BASE: [Doc; 6] = [
    doc(
        "a",
        "north",
        Some("controller reset guide"),
        Some("press reset twice"),
    ),
    doc(
        "b",
        "north",
        Some("fan noise"),
        Some("error E1234 on the controller"),
    ),
    doc(
        "c",
        "south",
        Some("controller controller firmware"),
        Some("update firmware"),
    ),
    doc("d", "south", Some("battery care"), None),
    doc("e", "north", None, Some("reset the battery")),
    doc(
        "f",
        "south",
        Some("reset codes and controller faults"),
        Some("E1234 means overheating"),
    ),
];

const MORE: [Doc; 3] = [
    doc("g", "north", Some("controller reset again"), None),
    doc("h", "south", Some("battery reset"), None),
    doc("i", "north", Some("unrelated words here"), None),
];

fn schema() -> Arc<Schema> {
    let json = HashMap::from([("ARROW:extension:name".to_string(), "arrow.json".to_string())]);
    Arc::new(Schema::new(vec![
        Field::new("key", DataType::Utf8, false),
        Field::new("metadata", DataType::Utf8, true).with_metadata(json),
        Field::new("title", DataType::Utf8, true),
        Field::new("body", DataType::Utf8, true),
    ]))
}

fn batch(docs: &[Doc]) -> RecordBatch {
    RecordBatch::try_new(
        schema(),
        vec![
            Arc::new(StringArray::from_iter_values(docs.iter().map(|d| d.key))),
            Arc::new(StringArray::from_iter_values(
                docs.iter()
                    .map(|d| format!(r#"{{"tenant":"{}"}}"#, d.tenant)),
            )),
            Arc::new(StringArray::from_iter(docs.iter().map(|d| d.title))),
            Arc::new(StringArray::from_iter(docs.iter().map(|d| d.body))),
        ],
    )
    .unwrap()
}

async fn write(dir: &tempfile::TempDir, docs: &[Doc]) -> Dataset {
    let reader = RecordBatchIterator::new(vec![Ok(batch(docs))], schema());
    Dataset::write(reader, dir.path().to_str().unwrap(), None)
        .await
        .unwrap()
}

async fn append(dataset: &mut Dataset, docs: &[Doc]) {
    let reader = RecordBatchIterator::new(vec![Ok(batch(docs))], schema());
    dataset
        .append(reader, Some(WriteParams::default()))
        .await
        .unwrap();
}

async fn upsert(dataset: Dataset, docs: &[Doc]) -> Dataset {
    let mut builder =
        MergeInsertBuilder::try_new(Arc::new(dataset), vec!["key".to_string()]).unwrap();
    builder.when_matched(WhenMatched::UpdateAll);
    builder.when_not_matched(WhenNotMatched::InsertAll);
    let (dataset, _) = builder
        .try_build()
        .unwrap()
        .execute_batches(vec![batch(docs)])
        .await
        .unwrap();
    Arc::unwrap_or_clone(dataset)
}

/// The AWS standard analyzer as far as Lance's simple tokenizer goes: no
/// stemming, stop words or folding.
fn params(max_token_length: usize) -> InvertedIndexParams {
    InvertedIndexParams::default()
        .base_tokenizer("simple".to_string())
        .lower_case(true)
        .stem(false)
        .remove_stop_words(false)
        .ascii_folding(false)
        .max_token_length(Some(max_token_length))
}

async fn index_with(dataset: &mut Dataset, column: &str, params: &InvertedIndexParams) {
    dataset
        .create_index(
            &[column],
            IndexType::Inverted,
            Some(format!("{column}_fts")),
            params,
            true,
        )
        .await
        .unwrap();
}

/// The index's max_token_length: exclusive, so 255-byte tokens are kept.
const MAX_TOKEN_LENGTH: usize = 256;

async fn index(dataset: &mut Dataset, column: &str) {
    index_with(dataset, column, &params(MAX_TOKEN_LENGTH)).await;
}

async fn append_segment(dataset: &mut Dataset, column: &str) {
    let mut options = OptimizeOptions::append();
    options.index_names = Some(vec![format!("{column}_fts")]);
    dataset.optimize_indices(&options).await.unwrap();
}

async fn search_with(
    dataset: &Dataset,
    column: &str,
    query: &str,
    filter: Option<(&str, bool)>,
) -> Hits {
    let mut scan = dataset.scan();
    scan.project(&["key"]).unwrap();
    scan.full_text_search(
        FullTextSearchQuery::new(query.to_string())
            .with_column(column.to_string())
            .unwrap(),
    )
    .unwrap();
    if let Some((filter, prefilter)) = filter {
        scan.filter(filter).unwrap();
        scan.prefilter(prefilter);
    }
    let batch = scan.try_into_batch().await.unwrap();
    let keys = batch
        .column_by_name("key")
        .unwrap()
        .as_any()
        .downcast_ref::<StringArray>()
        .unwrap()
        .clone();
    let scores = batch
        .column_by_name("_score")
        .unwrap()
        .as_any()
        .downcast_ref::<Float32Array>()
        .unwrap()
        .clone();
    let mut hits: Hits = (0..keys.len())
        .map(|i| (keys.value(i).to_string(), scores.value(i)))
        .collect();
    ranked(&mut hits);
    hits
}

async fn search(dataset: &Dataset, column: &str, query: &str) -> Hits {
    search_with(dataset, column, query, None).await
}

fn ranked(hits: &mut Hits) {
    hits.sort_by(|a, b| b.1.total_cmp(&a.1).then_with(|| a.0.cmp(&b.0)));
}

fn tokens(text: &str) -> Vec<String> {
    text.split(|c: char| !c.is_alphanumeric())
        .filter(|t| !t.is_empty() && t.len() < MAX_TOKEN_LENGTH)
        .map(str::to_lowercase)
        .collect()
}

/// Lucene BM25, as lance-index scores it, of the `scored` documents against
/// the corpus statistics of `stats`; null documents are not counted.
fn bm25(stats: &[Option<&str>], scored: &[(&str, &str)], query: &str) -> Hits {
    let corpus: Vec<Vec<String>> = stats.iter().flatten().map(|t| tokens(t)).collect();
    let n = corpus.len() as f32;
    let avgdl = corpus.iter().map(Vec::len).sum::<usize>() as f32 / n;
    let terms = tokens(query);
    let mut hits = Hits::new();
    for (key, text) in scored {
        let doc = tokens(text);
        let mut score = 0f32;
        for term in &terms {
            let freq = doc.iter().filter(|t| *t == term).count() as f32;
            if freq == 0.0 {
                continue;
            }
            let df = corpus.iter().filter(|t| t.contains(term)).count() as f32;
            let idf = ((n - df + 0.5) / (df + 0.5) + 1.0).ln();
            let norm = K1 * (1.0 - B + B * doc.len() as f32 / avgdl);
            score += idf * (K1 + 1.0) * freq / (freq + norm);
        }
        if score > 0.0 {
            hits.push((key.to_string(), score));
        }
    }
    ranked(&mut hits);
    hits
}

fn stats(docs: &[Doc]) -> Vec<Option<&'static str>> {
    docs.iter().map(|d| d.title).collect()
}

fn titled(docs: &[Doc]) -> Vec<(&'static str, &'static str)> {
    docs.iter()
        .filter_map(|d| d.title.map(|t| (d.key, t)))
        .collect()
}

fn only(hits: &Hits, keys: &[&str]) -> Hits {
    hits.iter()
        .filter(|h| keys.contains(&h.0.as_str()))
        .cloned()
        .collect()
}

fn merged(parts: &[Hits]) -> Hits {
    let mut hits = parts.concat();
    ranked(&mut hits);
    hits
}

/// Same keys with scores within tolerance, ranked in the same order except
/// among scores that tie within tolerance, whose order is arbitrary.
#[track_caller]
fn assert_hits(got: &Hits, want: &Hits) {
    let near = |a: f32, b: f32| (a - b).abs() <= 1e-5 * b.abs().max(1.0);
    let mut wanted: HashMap<&str, f32> = want.iter().map(|(k, s)| (k.as_str(), *s)).collect();
    let scores: Option<Vec<f32>> = got
        .iter()
        .map(|(k, s)| wanted.remove(k.as_str()).filter(|w| near(*s, *w)))
        .collect();
    let close = got.len() == want.len()
        && scores.is_some_and(|scores| {
            scores
                .iter()
                .enumerate()
                .all(|(i, a)| scores[i + 1..].iter().all(|b| *a >= *b || near(*a, *b)))
        });
    assert!(close, "got {got:?}\nwant {want:?}");
}

fn index_files(dir: &tempfile::TempDir) -> Vec<(String, u64)> {
    fn walk(dir: &std::path::Path, out: &mut Vec<std::path::PathBuf>) {
        for entry in std::fs::read_dir(dir).unwrap() {
            let path = entry.unwrap().path();
            if path.is_dir() {
                walk(&path, out);
            } else {
                out.push(path);
            }
        }
    }
    let root = dir.path().join("_indices");
    let mut paths = Vec::new();
    walk(&root, &mut paths);
    let mut files: Vec<(String, u64)> = paths
        .iter()
        .map(|p| {
            let name = p.strip_prefix(&root).unwrap().display().to_string();
            (name, std::fs::metadata(p).unwrap().len())
        })
        .collect();
    files.sort();
    files
}

async fn coverage(dataset: &Dataset, column: &str) -> Vec<Vec<u32>> {
    let name = format!("{column}_fts");
    dataset
        .load_indices()
        .await
        .unwrap()
        .iter()
        .filter(|i| i.name == name)
        .map(|i| {
            i.fragment_bitmap
                .as_ref()
                .map(|b| b.iter().collect())
                .unwrap_or_default()
        })
        .collect()
}

fn leak(s: String) -> &'static str {
    Box::leak(s.into_boxed_str())
}

#[tokio::test]
async fn indexed_scores_are_lucene_bm25_without_null_documents() {
    let dir = tempfile::tempdir().unwrap();
    let mut dataset = write(&dir, &BASE).await;
    index(&mut dataset, "title").await;
    let got = search(&dataset, "title", QUERY).await;
    assert_hits(&got, &bm25(&stats(&BASE), &titled(&BASE), QUERY));
    let with_null = bm25(
        &[stats(&BASE), vec![Some("")]].concat(),
        &titled(&BASE),
        QUERY,
    );
    assert_ne!(got[0].1, with_null[0].1);
}

#[tokio::test]
async fn a_repeated_query_term_counts_each_time() {
    let dir = tempfile::tempdir().unwrap();
    let mut dataset = write(&dir, &BASE).await;
    index(&mut dataset, "title").await;
    let once = search(&dataset, "title", "reset").await;
    let twice = search(&dataset, "title", "reset reset").await;
    assert_hits(&twice, &bm25(&stats(&BASE), &titled(&BASE), "reset reset"));
    assert!((twice[0].1 - 2.0 * once[0].1).abs() < 1e-4);
}

#[tokio::test]
async fn unindexed_rows_are_scored_with_different_statistics() {
    let dir = tempfile::tempdir().unwrap();
    let mut dataset = write(&dir, &BASE).await;
    index(&mut dataset, "title").await;
    append(&mut dataset, &MORE).await;
    let got = search(&dataset, "title", QUERY).await;
    let all = [BASE.as_slice(), &MORE].concat();
    let indexed_only = bm25(&stats(&BASE), &titled(&BASE), QUERY);
    let global = bm25(&stats(&all), &titled(&all), QUERY);
    let want = merged(&[indexed_only.clone(), only(&global, &["g", "h"])]);
    assert_hits(&got, &want);
    assert_ne!(indexed_only[0].1, global[0].1);
}

#[tokio::test]
async fn appended_segment_keeps_old_files_and_shares_statistics() {
    let dir = tempfile::tempdir().unwrap();
    let mut dataset = write(&dir, &BASE).await;
    index(&mut dataset, "title").await;
    append(&mut dataset, &MORE).await;
    let before = index_files(&dir);
    assert!(!before.is_empty());
    append_segment(&mut dataset, "title").await;
    let after = index_files(&dir);
    assert!(before.iter().all(|f| after.contains(f)));
    assert_eq!(after.len(), 2 * before.len());
    assert_eq!(coverage(&dataset, "title").await, vec![vec![0], vec![1]]);
    let all = [BASE.as_slice(), &MORE].concat();
    assert_hits(
        &search(&dataset, "title", QUERY).await,
        &bm25(&stats(&all), &titled(&all), QUERY),
    );
}

#[tokio::test]
async fn deleted_rows_count_until_compaction_rebuilds_the_segment() {
    let dir = tempfile::tempdir().unwrap();
    let mut dataset = write(&dir, &BASE).await;
    index(&mut dataset, "title").await;
    dataset.delete("key = 'a'").await.unwrap();
    let live: Vec<Doc> = BASE.iter().copied().filter(|d| d.key != "a").collect();
    assert_hits(
        &search(&dataset, "title", QUERY).await,
        &bm25(&stats(&BASE), &titled(&live), QUERY),
    );
    let options = CompactionOptions {
        materialize_deletions: true,
        materialize_deletions_threshold: 0.0,
        ..Default::default()
    };
    compact_files(&mut dataset, options, None).await.unwrap();
    dataset.checkout_latest().await.unwrap();
    assert_eq!(coverage(&dataset, "title").await, vec![vec![1]]);
    assert_hits(
        &search(&dataset, "title", QUERY).await,
        &bm25(&stats(&live), &titled(&live), QUERY),
    );
}

#[tokio::test]
async fn upserted_row_is_scored_against_statistics_holding_its_old_text() {
    let dir = tempfile::tempdir().unwrap();
    let mut dataset = write(&dir, &BASE).await;
    index(&mut dataset, "title").await;
    let new_c = doc("c", "south", Some("reset notes"), None);
    let dataset = upsert(dataset, &[new_c]).await;
    let got = search(&dataset, "title", QUERY).await;
    let old_and_new = [stats(&BASE), vec![new_c.title]].concat();
    let want = merged(&[
        only(&bm25(&stats(&BASE), &titled(&BASE), QUERY), &["a", "f"]),
        bm25(&old_and_new, &titled(&[new_c]), QUERY),
    ]);
    assert_hits(&got, &want);
}

#[tokio::test]
async fn filters_leave_statistics_and_prefilter_misses_later_segments() {
    let dir = tempfile::tempdir().unwrap();
    let mut dataset = write(&dir, &BASE).await;
    index(&mut dataset, "title").await;
    let unfiltered = search(&dataset, "title", QUERY).await;
    for prefilter in [true, false] {
        let got = search_with(&dataset, "title", QUERY, Some((NORTH, prefilter))).await;
        assert_hits(&got, &only(&unfiltered, &["a"]));
    }
    append(&mut dataset, &MORE[..2]).await;
    append_segment(&mut dataset, "title").await;
    let both = only(&search(&dataset, "title", QUERY).await, &["a", "g"]);
    assert_hits(
        &search_with(&dataset, "title", QUERY, Some((NORTH, false))).await,
        &both,
    );
    assert_hits(
        &search_with(&dataset, "title", QUERY, Some((NORTH, true))).await,
        &only(&both, &["a"]),
    );
    assert!(
        search_with(&dataset, "title", QUERY, Some(("key = 'g'", true)))
            .await
            .is_empty()
    );
}

#[tokio::test]
async fn columns_keep_their_own_statistics() {
    let dir = tempfile::tempdir().unwrap();
    let mut dataset = write(&dir, &BASE).await;
    index(&mut dataset, "title").await;
    index(&mut dataset, "body").await;
    let bodies: Vec<Option<&str>> = BASE.iter().map(|d| d.body).collect();
    let scored: Vec<(&str, &str)> = BASE
        .iter()
        .filter_map(|d| d.body.map(|b| (d.key, b)))
        .collect();
    assert_hits(
        &search(&dataset, "body", "reset E1234").await,
        &bm25(&bodies, &scored, "reset E1234"),
    );
    assert_hits(
        &search(&dataset, "title", QUERY).await,
        &bm25(&stats(&BASE), &titled(&BASE), QUERY),
    );
}

fn list_batch(rows: &[(&str, Option<&[&str]>)]) -> RecordBatch {
    let mut texts = ListBuilder::new(StringBuilder::new());
    for (_, list) in rows {
        for s in list.unwrap_or_default() {
            texts.values().append_value(s);
        }
        texts.append(list.is_some());
    }
    let keys = StringArray::from_iter_values(rows.iter().map(|r| r.0));
    RecordBatch::try_from_iter([
        ("key", Arc::new(keys) as Arc<dyn Array>),
        ("text", Arc::new(texts.finish())),
    ])
    .unwrap()
}

/// A list as the oracle sees it: elements joined, or `None` when it has no
/// tokens.
fn joined(list: Option<&[&str]>) -> Option<String> {
    list.map(|l| l.join(" ")).filter(|t| !tokens(t).is_empty())
}

#[tokio::test]
async fn a_string_list_is_one_document_and_an_empty_one_does_not_count() {
    const ROWS: [(&str, Option<&[&str]>); 6] = [
        ("a", Some(&["controller reset", "guide"])),
        ("b", Some(&["fan", "noise"])),
        ("c", Some(&["controller", "controller firmware"])),
        ("d", Some(&[])),
        ("e", Some(&["--"])),
        ("f", None),
    ];
    const MORE_ROWS: [(&str, Option<&[&str]>); 2] =
        [("g", Some(&["reset", "again"])), ("h", Some(&[]))];
    let dir = tempfile::tempdir().unwrap();
    let batch = list_batch(&ROWS);
    let reader = RecordBatchIterator::new(vec![Ok(batch.clone())], batch.schema());
    let mut dataset = Dataset::write(reader, dir.path().to_str().unwrap(), None)
        .await
        .unwrap();
    index(&mut dataset, "text").await;
    let batch = list_batch(&MORE_ROWS);
    let reader = RecordBatchIterator::new(vec![Ok(batch.clone())], batch.schema());
    dataset.append(reader, None).await.unwrap();

    let texts: Vec<(&str, Option<String>)> = ROWS
        .iter()
        .chain(&MORE_ROWS)
        .map(|(key, list)| (*key, joined(*list)))
        .collect();
    let stats =
        |n: usize| -> Vec<Option<&str>> { texts[..n].iter().map(|t| t.1.as_deref()).collect() };
    let scored = |keys: &[&str]| -> Vec<(&str, &str)> {
        texts
            .iter()
            .filter(|t| keys.contains(&t.0))
            .filter_map(|t| t.1.as_deref().map(|text| (t.0, text)))
            .collect()
    };
    let indexed = bm25(&stats(ROWS.len()), &scored(&["a", "b", "c"]), QUERY);
    let flat = bm25(&stats(texts.len()), &scored(&["g"]), QUERY);
    assert_hits(
        &search(&dataset, "text", QUERY).await,
        &merged(&[indexed.clone(), flat]),
    );
    let empty_counted = bm25(
        &[stats(ROWS.len()), vec![Some(""), Some("")]].concat(),
        &scored(&["a", "b", "c"]),
        QUERY,
    );
    assert_ne!(indexed[0].1, empty_counted[0].1);
}

#[tokio::test]
async fn max_token_length_is_exclusive() {
    let words: Vec<String> = [254, 255, 256].iter().map(|n| "z".repeat(*n)).collect();
    let docs: Vec<Doc> = words
        .iter()
        .map(|w| {
            let key = leak(format!("t{}", w.len()));
            doc(key, "n", Some(leak(format!("w {w}"))), None)
        })
        .collect();
    let dir = tempfile::tempdir().unwrap();
    let mut dataset = write(&dir, &docs).await;
    let mut found = Vec::new();
    for max in [255, 256] {
        index_with(&mut dataset, "title", &params(max)).await;
        let mut keys = Vec::new();
        for word in &words {
            keys.extend(
                search(&dataset, "title", word)
                    .await
                    .into_iter()
                    .map(|h| h.0),
            );
        }
        found.push(keys);
    }
    assert_eq!(found, [vec!["t254"], vec!["t254", "t255"]]);
}

#[tokio::test]
async fn simple_tokenizer_keeps_a_cjk_run_whole() {
    let dir = tempfile::tempdir().unwrap();
    let mut dataset = write(&dir, &[doc("r", "n", Some("東京タワー 見学"), None)]).await;
    index(&mut dataset, "title").await;
    assert_eq!(search(&dataset, "title", "東京タワー").await.len(), 1);
    assert!(search(&dataset, "title", "東京").await.is_empty());
}

#[tokio::test]
#[ignore = "timing only: cargo test --release -p weed-vector-core --test fts_feasibility unindexed_scan_timing -- --ignored --nocapture"]
async fn unindexed_scan_timing() {
    let dir = tempfile::tempdir().unwrap();
    let mut dataset = write(&dir, &BASE).await;
    index(&mut dataset, "title").await;
    let docs: Vec<Doc> = (0..50_000)
        .map(|i| {
            let title = leak(format!("part {i} manual page {} reset", i % 97));
            doc(leak(format!("x{i}")), "n", Some(title), None)
        })
        .collect();
    append(&mut dataset, &docs).await;
    let started = std::time::Instant::now();
    let hits = search(&dataset, "title", "page 42").await;
    assert!(hits.len() >= docs.len(), "{} hits", hits.len());
    eprintln!(
        "50k unindexed rows: {} hits in {:?}",
        hits.len(),
        started.elapsed()
    );
}
