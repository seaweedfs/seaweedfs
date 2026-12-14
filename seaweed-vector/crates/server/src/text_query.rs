//! QueryTextVectors: BM25 over text-search fields, alone or fused with the
//! vector ranking by reciprocal rank fusion.

use std::collections::{HashMap, HashSet};

use arrow_array::cast::AsArray;
use arrow_array::types::UInt64Type;
use arrow_array::{Array, StringArray};
use futures::TryStreamExt;
use lance::Dataset;
use lance::dataset::ProjectionRequest;
use tonic::Status;
use weed_lance_worker::text_index;
use weed_vector_core::index;
use weed_vector_core::indexed_filter;
use weed_vector_core::query::{self, Query};
use weed_vector_core::table::VectorTable;
use weed_vector_core::text_search;

use crate::pb::vector as pb;
use crate::service::{
    KEY_COLUMN, TIE_MARGIN, VECTOR_COLUMN, VectorServer, hydrate, internal, invalid, page,
    paged_probes, table_id, take_page_lease, ties_past_fetch, within_deadline,
};

const RRF_K: f64 = 60.0;
const MAX_WINDOW: usize = 10_000;

/// The candidates each ranking contributes to a hybrid query of `top_k`.
pub(crate) fn window(top_k: usize) -> usize {
    (4 * top_k).clamp(100, MAX_WINDOW)
}

/// A row's summed BM25 score and its per-field scores, in request order.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct TextHit {
    pub key: String,
    pub row_id: u64,
    pub score: f64,
    pub fields: Vec<(String, f32)>,
}

#[derive(Debug, Clone, PartialEq)]
pub(crate) struct VectorHit {
    pub key: String,
    pub row_id: u64,
    pub distance: f32,
}

/// One ranked result: its RRF score in a hybrid query, the fields it
/// matched and its distance when it is in the vector ranking.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct Ranked {
    pub key: String,
    pub row_id: u64,
    pub fused: Option<f64>,
    pub fields: Vec<(String, f32)>,
    pub distance: Option<f32>,
}

/// Orders text hits by summed score, then key.
pub(crate) fn rank_text(hits: &mut [TextHit]) {
    hits.sort_by(|a, b| b.score.total_cmp(&a.score).then_with(|| a.key.cmp(&b.key)));
}

/// Fuses ranked text and vector hits: each list a hit appears in adds
/// 1 / (60 + rank), ranks from 1; ties go by key.
pub(crate) fn fuse(text: &[TextHit], vector: &[VectorHit], top_k: usize) -> Vec<Ranked> {
    let mut fused: HashMap<&str, Ranked> = HashMap::new();
    let mut ranks: HashMap<&str, Vec<u64>> = HashMap::new();
    for (rank, hit) in text.iter().enumerate() {
        ranks.entry(&hit.key).or_default().push(rank as u64 + 1);
        let entry = fused.entry(&hit.key).or_insert_with(|| Ranked {
            key: hit.key.clone(),
            row_id: hit.row_id,
            fused: Some(0.0),
            fields: Vec::new(),
            distance: None,
        });
        *entry.fused.as_mut().unwrap() += 1.0 / (RRF_K + rank as f64 + 1.0);
        entry.fields = hit.fields.clone();
    }
    for (rank, hit) in vector.iter().enumerate() {
        ranks.entry(&hit.key).or_default().push(rank as u64 + 1);
        let entry = fused.entry(&hit.key).or_insert_with(|| Ranked {
            key: hit.key.clone(),
            row_id: hit.row_id,
            fused: Some(0.0),
            fields: Vec::new(),
            distance: None,
        });
        *entry.fused.as_mut().unwrap() += 1.0 / (RRF_K + rank as f64 + 1.0);
        entry.distance = Some(hit.distance);
    }
    // Sums equal in exact arithmetic can differ by a float step, so order
    // by the exact fraction and leave the float for the response.
    let mut ranked: Vec<((u128, u128), Ranked)> = fused
        .into_values()
        .map(|r| (rrf_fraction(&ranks[r.key.as_str()]), r))
        .collect();
    ranked.sort_by(|(a, ra), (b, rb)| {
        (b.0 * a.1)
            .cmp(&(a.0 * b.1))
            .then_with(|| ra.key.cmp(&rb.key))
    });
    ranked.truncate(top_k);
    ranked.into_iter().map(|(_, r)| r).collect()
}

/// The sum of 1 / (60 + rank) over `ranks` as numerator and denominator.
pub(crate) fn rrf_fraction(ranks: &[u64]) -> (u128, u128) {
    ranks.iter().fold((0, 1), |(num, den), rank| {
        let d = u128::from(RRF_K as u64 + rank);
        (num * d + den, den * d)
    })
}

/// A text-search field a query may search: its column and language.
struct Searchable {
    key: String,
    column: String,
    language: String,
}

fn searchable(dataset: &Dataset, texts: &[pb::QueryText]) -> Result<Vec<Searchable>, Status> {
    let fields = text_index::fields_of(dataset);
    let mut seen = HashSet::new();
    let mut out = Vec::with_capacity(texts.len());
    for text in texts {
        if !seen.insert(text.metadata_key.as_str()) {
            return Err(Status::invalid_argument(format!(
                "metadata key {} is searched twice",
                text.metadata_key
            )));
        }
        let field = fields.iter().find(|f| f.key == text.metadata_key);
        match field.and_then(|f| f.status().map(|status| (f, status))) {
            Some((field, text_index::ACTIVE)) => out.push(Searchable {
                key: field.key.clone(),
                column: field.column.clone().unwrap_or_default(),
                language: field.language.clone(),
            }),
            Some(_) => {
                return Err(Status::failed_precondition(format!(
                    "text-search field {} is BUILDING",
                    text.metadata_key
                )));
            }
            None => {
                return Err(Status::invalid_argument(format!(
                    "metadata key {} is not searchable as text",
                    text.metadata_key
                )));
            }
        }
    }
    Ok(out)
}

/// The rows `filter` keeps, or None for no filter.
async fn filtered_rows(dataset: &Dataset, filter: &str) -> Result<Option<HashSet<u64>>, Status> {
    if filter.is_empty() {
        return Ok(None);
    }
    let mut scan = dataset.scan();
    weed_vector_core::query::apply_filter(dataset, &mut scan, filter).map_err(invalid)?;
    scan.project(&[KEY_COLUMN]).map_err(internal)?;
    scan.with_row_id();
    let mut stream = scan.try_into_stream().await.map_err(internal)?;
    let mut rows = HashSet::new();
    while let Some(batch) = stream.try_next().await.map_err(internal)? {
        let ids = batch
            .column_by_name("_rowid")
            .ok_or_else(|| Status::internal("filter scan returned no row ids"))?
            .as_primitive::<UInt64Type>();
        rows.extend(ids.values().iter().copied());
    }
    Ok(Some(rows))
}

/// The keys of `row_ids`, in their order.
async fn keys_of(dataset: &Dataset, row_ids: &[u64]) -> Result<Vec<String>, Status> {
    if row_ids.is_empty() {
        return Ok(Vec::new());
    }
    let batch = dataset
        .take_rows(
            row_ids,
            ProjectionRequest::from_columns([KEY_COLUMN], dataset.schema()),
        )
        .await
        .map_err(internal)?;
    let keys = batch
        .column_by_name(KEY_COLUMN)
        .and_then(|c| c.as_any().downcast_ref::<StringArray>())
        .ok_or_else(|| Status::internal("rows returned no keys"))?;
    if keys.len() != row_ids.len() {
        return Err(Status::internal("rows changed while the query read them"));
    }
    Ok((0..keys.len()).map(|i| keys.value(i).to_string()).collect())
}

/// Each matching row's per-field scores, in request order.
type Matched = HashMap<u64, Vec<Option<f32>>>;

/// A row's per-field scores under their metadata keys.
fn named(fields: &[Searchable], scores: &[Option<f32>]) -> Vec<(String, f32)> {
    fields
        .iter()
        .zip(scores)
        .filter_map(|(field, score)| score.map(|s| (field.key.clone(), s)))
        .collect()
}

/// The `limit` best rows matching the query texts, ranked by summed score
/// and then key, and every matching row's per-field scores. Rows the filter
/// drops are gone before any ranking, and keys are read only for rows that
/// can rank within `limit`, ties at its edge included.
async fn text_hits(
    dataset: &Dataset,
    fields: &[Searchable],
    texts: &[pb::QueryText],
    allowed: Option<&HashSet<u64>>,
    limit: usize,
) -> Result<(Vec<TextHit>, Matched), Status> {
    let mut per_field = Vec::with_capacity(fields.len());
    for (field, text) in fields.iter().zip(texts) {
        let mut matches = text_search::bm25(dataset, &field.column, &field.language, &text.text)
            .await
            .map_err(internal)?;
        if let Some(allowed) = allowed {
            matches.retain(|m| allowed.contains(&m.row_id));
        }
        per_field.push(matches);
    }
    let matched: Matched = text_search::sum_fields(&per_field);
    let mut scored: Vec<(u64, f64)> = matched
        .iter()
        .map(|(row_id, scores)| {
            (
                *row_id,
                scores.iter().flatten().map(|s| f64::from(*s)).sum(),
            )
        })
        .collect();
    if limit > 0 && scored.len() > limit {
        scored.select_nth_unstable_by(limit - 1, |a, b| b.1.total_cmp(&a.1));
        let cutoff = scored[limit - 1].1;
        scored.retain(|(_, score)| *score >= cutoff);
    }
    let row_ids: Vec<u64> = scored.iter().map(|(row_id, _)| *row_id).collect();
    let keys = keys_of(dataset, &row_ids).await?;
    let mut hits: Vec<TextHit> = scored
        .into_iter()
        .zip(keys)
        .map(|((row_id, score), key)| TextHit {
            key,
            row_id,
            score,
            fields: named(fields, &matched[&row_id]),
        })
        .collect();
    rank_text(&mut hits);
    hits.truncate(limit);
    Ok((hits, matched))
}

impl VectorServer {
    pub(crate) async fn query_text(
        &self,
        req: pb::QueryTextVectorsRequest,
    ) -> Result<pb::QueryTextVectorsResponse, Status> {
        let started = std::time::Instant::now();
        let (lease_seconds, page_lease, digest) = req
            .query
            .as_ref()
            .map(|q| {
                (
                    q.page_lease_seconds,
                    q.page_lease.clone(),
                    q.request_digest.clone(),
                )
            })
            .unwrap_or_default();
        within_deadline(
            lease_seconds,
            &page_lease,
            &digest,
            started,
            |deadline| self.query_text_within(req, started, deadline),
            |response: &pb::QueryTextVectorsResponse| response.page_lease.as_str(),
        )
        .await
    }

    async fn query_text_within(
        &self,
        req: pb::QueryTextVectorsRequest,
        started: std::time::Instant,
        deadline: Option<tokio::time::Instant>,
    ) -> Result<pb::QueryTextVectorsResponse, Status> {
        let query = req
            .query
            .ok_or_else(|| Status::invalid_argument("missing query"))?;
        let table = query
            .table
            .as_ref()
            .ok_or_else(|| Status::invalid_argument("missing table"))?;
        if req.texts.is_empty() {
            return Err(Status::invalid_argument("a text query needs query texts"));
        }
        if query.top_k == 0 {
            return Err(Status::invalid_argument("top_k must be positive"));
        }
        if query.postfilter {
            return Err(Status::invalid_argument(
                "a text or hybrid query filters before ranking; postfilter is not supported",
            ));
        }
        let top_k = query.top_k as usize;
        let (dataset, query_lease) = self
            .read_leased(table, &query.page_lease, &query.request_digest)
            .await?;
        let hybrid = !query.query_vector.is_empty();
        let resolved = if hybrid {
            let resolved =
                VectorTable::resolve(&dataset, None, Some(KEY_COLUMN)).map_err(invalid)?;
            if query.query_vector.len() != resolved.dimension {
                return Err(Status::invalid_argument(format!(
                    "query vector carries {} floats, the index dimension is {}",
                    query.query_vector.len(),
                    resolved.dimension
                )));
            }
            Some(resolved)
        } else {
            None
        };
        let fields = searchable(&dataset, &req.texts)?;
        let filter_keys = if query.filter.is_empty() {
            Default::default()
        } else {
            indexed_filter::filter_keys(&dataset, &query.filter).unwrap_or_default()
        };
        let index = table.id.join("/");
        let record = || {
            self.filter_stats
                .record(&index, table_id(&dataset), &filter_keys, started.elapsed())
        };
        let allowed = filtered_rows(&dataset, &query.filter).await?;
        // A filter no row passes leaves both rankings empty.
        if allowed.as_ref().is_some_and(HashSet::is_empty) {
            record();
            return Ok(pb::QueryTextVectorsResponse {
                version: dataset.version().version,
                ..Default::default()
            });
        }
        let paged =
            query.page_size > 0 || !query.page_lease.is_empty() || query.page_lease_seconds > 0;
        let nprobes = paged_probes(&dataset, hybrid && paged).await?;
        let limit = if hybrid { window(top_k) } else { top_k };
        let (text, matched) =
            text_hits(&dataset, &fields, &req.texts, allowed.as_ref(), limit).await?;

        let mut ranked = if let Some(resolved) = resolved {
            let window = limit;
            let mut ann = Query {
                vector: query.query_vector.clone(),
                // Candidates past the window, so a tie running across its cut is cut
                // by key; only a fetch short of the window falls back to exact scoring.
                k: window.saturating_add(window.min(TIE_MARGIN)),
                filter: (!query.filter.is_empty()).then(|| query.filter.clone()),
                postfilter: false,
                distance: index::distance_metric(&dataset, VECTOR_COLUMN),
                nprobes,
                index_segments: None,
                fragments: None,
                exact_match_limit: self.exact_match_limit,
            };
            // The vector fetch widens until the ties at the window's cut end,
            // so the cut falls by key, paged or not.
            let mut hits = loop {
                let mut hits = query::ann_with_scope(&dataset, &resolved, &ann, None, window)
                    .await
                    .map_err(internal)?;
                hits.sort_by(|a, b| {
                    a.distance
                        .total_cmp(&b.distance)
                        .then_with(|| a.key.cmp(&b.key))
                });
                // Only a paged query searches again, since its pages must
                // agree; an unpaged one keeps its single search.
                if !paged || !ties_past_fetch(&hits, window, ann.k) {
                    break hits;
                }
                // The last widening fetches a row past the cap: a tie still
                // running past it is wider than the cap, and Lance kept an
                // arbitrary part of it, so no page order would hold.
                if ann.k > self.max_tie_fetch {
                    return Err(Status::invalid_argument(format!(
                        "more than {} vectors tie at the page cut; query with a smaller topK",
                        self.max_tie_fetch
                    )));
                }
                ann.k = ann
                    .k
                    .saturating_mul(2)
                    .min(self.max_tie_fetch.saturating_add(1));
            };
            hits.truncate(window);
            let vector: Vec<VectorHit> = hits
                .into_iter()
                .map(|h| VectorHit {
                    key: h.key,
                    row_id: h.row_id,
                    distance: h.distance,
                })
                .collect();
            let mut fused = fuse(&text, &vector, top_k);
            // A vector hit whose text match ranked past the window still
            // matched; report its field scores.
            for hit in fused.iter_mut().filter(|hit| hit.fields.is_empty()) {
                if let Some(scores) = matched.get(&hit.row_id) {
                    hit.fields = named(&fields, scores);
                }
            }
            fused
        } else {
            text.into_iter()
                .map(|hit| Ranked {
                    key: hit.key,
                    row_id: hit.row_id,
                    fused: None,
                    fields: hit.fields,
                    distance: None,
                })
                .collect()
        };

        let (total_hits, more) = page(&mut ranked, query.page_offset, query.page_size);
        let row_ids: Vec<u64> = ranked.iter().map(|r| r.row_id).collect();
        let (mut metas, mut data) =
            hydrate(&dataset, &row_ids, query.return_metadata, query.return_data).await?;
        let page_lease = take_page_lease(
            &dataset,
            query.page_lease_seconds,
            &query.request_digest,
            more,
            query_lease.is_some(),
            deadline,
        )
        .await?;
        record();
        Ok(pb::QueryTextVectorsResponse {
            vectors: ranked
                .into_iter()
                .map(|r| pb::TextQueryResult {
                    metadata: metas.remove(&r.key).flatten(),
                    data: data.remove(&r.key).unwrap_or_default(),
                    fused: r.fused.map(|f| f as f32),
                    bm25_scores: r
                        .fields
                        .into_iter()
                        .map(|(metadata_key, score)| pb::Bm25Score {
                            metadata_key,
                            score,
                        })
                        .collect(),
                    vector_distance: r.distance,
                    key: r.key,
                })
                .collect(),
            version: dataset.version().version,
            page_lease,
            total_hits: total_hits as u32,
        })
    }
}
