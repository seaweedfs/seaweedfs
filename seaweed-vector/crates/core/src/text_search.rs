//! BM25 over a text-search field: the published segments of its inverted
//! index and the rows no segment covers yet, scored with one set of corpus
//! statistics, the way Lucene counts them.

use std::collections::HashMap;
use std::sync::Arc;

use anyhow::{Context, Result};
use arrow_array::Array;
use arrow_array::cast::AsArray;
use arrow_array::types::UInt64Type;
use futures::TryStreamExt;
use lance::Dataset;
use lance::deps::datafusion::execution::TaskContext;
use lance::deps::datafusion::physical_plan::ExecutionPlan;
use lance::index::{DatasetIndexExt, DatasetIndexInternalExt};
use lance::io::exec::PreFilterSource;
use lance::io::exec::fts::MatchQueryExec;
use lance_index::metrics::NoOpMetricsCollector;
use lance_index::scalar::inverted::document_tokenizer::LanceTokenizer;
use lance_index::scalar::inverted::query::{
    FtsSearchParams, MatchQuery, Tokens, collect_query_tokens,
};
use lance_index::scalar::inverted::{
    InvertedIndex, MemBM25Scorer, Scorer, build_global_bm25_scorer,
};
use lance_table::format::{Fragment, IndexMetadata};
use roaring::RoaringBitmap;
use weed_lance_worker::text_index;

/// One row's BM25 score for one field.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Match {
    pub row_id: u64,
    pub score: f32,
}

/// The committed segments of `column`'s inverted index.
async fn segments(dataset: &Dataset, column: &str) -> Result<Vec<IndexMetadata>> {
    let name = text_index::index_name(column);
    Ok(dataset
        .load_indices()
        .await?
        .iter()
        .filter(|index| index.name == name)
        .cloned()
        .collect())
}

/// Every live row of `dataset` whose `column` matches `text`, with its BM25
/// score. Rows the index covers and rows it does not share N, the average
/// document length and each term's document frequency.
pub async fn bm25(
    dataset: &Dataset,
    column: &str,
    language: &str,
    text: &str,
) -> Result<Vec<Match>> {
    let segments = segments(dataset, column).await?;
    let mut indices = Vec::with_capacity(segments.len());
    for segment in &segments {
        let index = dataset
            .open_scalar_index(column, &segment.uuid, &NoOpMetricsCollector)
            .await?;
        let inverted = index
            .as_any()
            .downcast_ref::<InvertedIndex>()
            .with_context(|| {
                format!(
                    "index {} on {column} is not an inverted index",
                    segment.name
                )
            })?;
        indices.push(Arc::new(inverted.clone()));
    }
    let mut tokenizer = match indices.first() {
        Some(index) => index.tokenizer(),
        None => text_index::index_params(language)?.build()?,
    };
    let tokens = collect_query_tokens(text, &mut tokenizer);
    if tokens.is_empty() {
        return Ok(Vec::new());
    }
    let mut scorer = if indices.is_empty() {
        MemBM25Scorer::new(
            0,
            0,
            (&tokens).into_iter().map(|t| (t.clone(), 0)).collect(),
        )
    } else {
        build_global_bm25_scorer(&indices, &tokens, &FtsSearchParams::new(), None).await?
    };

    let covered = segments
        .iter()
        .filter_map(|s| s.fragment_bitmap.as_ref())
        .fold(RoaringBitmap::new(), |all, bitmap| all | bitmap);
    let uncovered: Vec<Fragment> = dataset
        .get_fragments()
        .into_iter()
        .filter(|f| !covered.contains(f.id() as u32))
        .map(|f| f.metadata().clone())
        .collect();
    let docs = count_uncovered(dataset, column, uncovered, &tokens, tokenizer, &mut scorer).await?;

    let mut matches: Vec<Match> = docs
        .into_iter()
        .map(|(row_id, doc_tokens, counts)| Match {
            row_id,
            score: score(&scorer, &tokens, doc_tokens, &counts),
        })
        .filter(|m| m.score > 0.0)
        .collect();
    if !indices.is_empty() {
        let exec = MatchQueryExec::new(
            Arc::new(dataset.clone()),
            MatchQuery::new(text.to_string()).with_column(Some(column.to_string())),
            FtsSearchParams::new(),
            PreFilterSource::None,
        )
        .with_base_scorer(Arc::new(scorer));
        let mut stream = exec.execute(0, Arc::new(TaskContext::default()))?;
        while let Some(batch) = stream.try_next().await? {
            let row_ids = batch.column(0).as_primitive::<UInt64Type>();
            let scores = batch
                .column(1)
                .as_primitive::<arrow_array::types::Float32Type>();
            matches.extend(
                row_ids
                    .values()
                    .iter()
                    .zip(scores.values())
                    .map(|(&row_id, &score)| Match { row_id, score }),
            );
        }
    }
    Ok(matches)
}

/// Tokenizes `column` in the `uncovered` fragments, adds each document to
/// `scorer` as the index adds one, and returns the documents holding a query
/// term: row id, token count and each query term's count.
async fn count_uncovered(
    dataset: &Dataset,
    column: &str,
    uncovered: Vec<Fragment>,
    tokens: &Tokens,
    mut tokenizer: Box<dyn LanceTokenizer>,
    scorer: &mut MemBM25Scorer,
) -> Result<Vec<(u64, u32, Vec<u32>)>> {
    let mut docs = Vec::new();
    if uncovered.is_empty() {
        return Ok(docs);
    }
    let mut scan = dataset.scan();
    scan.with_fragments(uncovered);
    scan.project(&[column])?;
    scan.with_row_id();
    let mut stream = scan.try_into_stream().await?;
    while let Some(batch) = stream.try_next().await? {
        let lists = batch
            .column_by_name(column)
            .with_context(|| format!("scan of {column} returned no column"))?
            .as_list::<i32>();
        let row_ids = batch
            .column_by_name("_rowid")
            .context("scan returned no row ids")?
            .as_primitive::<UInt64Type>();
        for i in 0..batch.num_rows() {
            if lists.is_null(i) {
                continue;
            }
            let values = lists.value(i);
            let mut doc_tokens = 0u32;
            let mut counts = vec![0u32; tokens.len()];
            for text in values.as_string::<i32>().iter().flatten() {
                let mut stream = tokenizer.token_stream_for_doc(text);
                while stream.advance() {
                    doc_tokens += 1;
                    if let Some(at) = tokens.token_index(&stream.token().text) {
                        counts[at] += 1;
                    }
                }
            }
            if doc_tokens == 0 {
                continue;
            }
            scorer.total_tokens += u64::from(doc_tokens);
            scorer.num_docs += 1;
            for (at, count) in counts.iter().enumerate() {
                if *count > 0 {
                    *scorer
                        .token_docs
                        .entry(tokens.get_token(at).to_string())
                        .or_default() += 1;
                }
            }
            if counts.iter().any(|c| *c > 0) {
                docs.push((row_ids.value(i), doc_tokens, counts));
            }
        }
    }
    Ok(docs)
}

/// Each query term counts once per occurrence in the query, as the index
/// scores it; `counts` holds a term's count at its `token_index`.
fn score(scorer: &MemBM25Scorer, tokens: &Tokens, doc_tokens: u32, counts: &[u32]) -> f32 {
    tokens
        .into_iter()
        .filter_map(|token| {
            let count = counts[tokens.token_index(token)?];
            (count > 0).then(|| scorer.query_weight(token) * scorer.doc_weight(count, doc_tokens))
        })
        .sum()
}

/// Per-field matches summed by row, fields in request order: the row and its
/// per-field scores, aligned with the fields.
pub fn sum_fields(fields: &[Vec<Match>]) -> HashMap<u64, Vec<Option<f32>>> {
    let mut rows: HashMap<u64, Vec<Option<f32>>> = HashMap::new();
    for (at, matches) in fields.iter().enumerate() {
        for m in matches {
            rows.entry(m.row_id)
                .or_insert_with(|| vec![None; fields.len()])[at] = Some(m.score);
        }
    }
    rows
}
