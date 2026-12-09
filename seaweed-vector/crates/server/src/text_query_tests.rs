//! Full-text and hybrid queries through QueryTextVectors, scored against a
//! Lucene BM25 oracle over the rows the index and the scan both count.

use std::collections::{HashMap, HashSet};

use lance::Dataset;
use lance::index::DatasetIndexExt;
use lance_index::IndexType;
use tonic::{Code, Request};
use weed_lance_worker::text_index;

use crate::pb::vector::{self as pb, vector_service_server::VectorService};
use crate::service::{VectorServer, json_to_struct};
use crate::text_query::{TextHit, VectorHit, fuse, rrf_fraction};

const K1: f32 = 1.2;
const B: f32 = 0.75;
const NORTH: &str = "COALESCE(json_extract(`metadata`, '$[\"tenant\"]') = '\"north\"', false)";

struct Fixture {
    server: VectorServer,
    table: pb::Table,
}

impl Fixture {
    async fn new(keys: &[&str]) -> Self {
        let bucket = format!(
            "tq-{:x}",
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        );
        let fixture = Self {
            server: VectorServer::new().with_schemes(&["shared-memory"]),
            table: pb::Table {
                id: vec![bucket.clone(), "vector".into(), "x".into()],
                location: format!("shared-memory://{bucket}/vector/x"),
                ..Default::default()
            },
        };
        fixture
            .server
            .create_index(Request::new(pb::CreateIndexRequest {
                table: Some(fixture.table.clone()),
                dimension: 2,
                distance_metric: pb::DistanceMetric::L2 as i32,
                text_search_fields: keys
                    .iter()
                    .map(|k| pb::TextSearchField {
                        key: k.to_string(),
                        ..Default::default()
                    })
                    .collect(),
                ..Default::default()
            }))
            .await
            .unwrap();
        fixture
    }

    async fn put(&self, rows: &[(&str, [f32; 2], serde_json::Value)]) {
        self.server
            .put_vectors(Request::new(pb::PutVectorsRequest {
                table: Some(self.table.clone()),
                vectors: rows
                    .iter()
                    .map(|(key, data, meta)| pb::Vector {
                        key: key.to_string(),
                        data: data.to_vec(),
                        metadata: meta.as_object().cloned().map(json_to_struct),
                    })
                    .collect(),
            }))
            .await
            .unwrap();
    }

    async fn dataset(&self) -> Dataset {
        Dataset::open(&self.table.location).await.unwrap()
    }

    /// Builds the inverted index of `key`'s column over the rows written so
    /// far, as the worker publishes a segment.
    async fn index(&self, key: &str) {
        let mut dataset = self.dataset().await;
        let field = text_index::columns(&arrow_schema::Schema::from(dataset.schema()))
            .into_iter()
            .find(|f| f.key == key)
            .unwrap();
        let column = field.column.unwrap();
        dataset
            .create_index(
                &[column.as_str()],
                IndexType::Inverted,
                Some(text_index::index_name(&column)),
                &text_index::index_params(&field.language).unwrap(),
                true,
            )
            .await
            .unwrap();
    }

    async fn query(
        &self,
        texts: &[(&str, &str)],
        vector: Option<[f32; 2]>,
        top_k: u32,
        filter: &str,
    ) -> Result<pb::QueryTextVectorsResponse, tonic::Status> {
        self.query_page(texts, vector, top_k, filter, 0, 0).await
    }

    async fn query_page(
        &self,
        texts: &[(&str, &str)],
        vector: Option<[f32; 2]>,
        top_k: u32,
        filter: &str,
        offset: u32,
        size: u32,
    ) -> Result<pb::QueryTextVectorsResponse, tonic::Status> {
        self.server
            .query_text_vectors(Request::new(pb::QueryTextVectorsRequest {
                query: Some(pb::QueryVectorsRequest {
                    table: Some(self.table.clone()),
                    query_vector: vector.map(|v| v.to_vec()).unwrap_or_default(),
                    top_k,
                    filter: filter.to_string(),
                    page_offset: offset,
                    page_size: size,
                    ..Default::default()
                }),
                texts: texts
                    .iter()
                    .map(|(key, text)| pb::QueryText {
                        metadata_key: key.to_string(),
                        text: text.to_string(),
                    })
                    .collect(),
            }))
            .await
            .map(|r| r.into_inner())
    }
}

fn tokens(text: &str) -> Vec<String> {
    text.split(|c: char| !c.is_alphanumeric())
        .filter(|t| !t.is_empty())
        .map(str::to_lowercase)
        .collect()
}

/// Lucene BM25 of each `scored` document against the corpus `counted`,
/// keyed by document key.
fn oracle(counted: &[Vec<String>], scored: &[(&str, &str)], query: &str) -> HashMap<String, f32> {
    let n = counted.len() as f32;
    let avgdl = counted.iter().map(Vec::len).sum::<usize>() as f32 / n;
    let terms = tokens(query);
    let mut scores = HashMap::new();
    for (key, text) in scored {
        let doc = tokens(text);
        let mut score = 0f32;
        for term in &terms {
            let freq = doc.iter().filter(|t| *t == term).count() as f32;
            if freq == 0.0 {
                continue;
            }
            let df = counted.iter().filter(|d| d.contains(term)).count() as f32;
            let idf = ((n - df + 0.5) / (df + 0.5) + 1.0).ln();
            let norm = K1 * (1.0 - B + B * doc.len() as f32 / avgdl);
            score += idf * (K1 + 1.0) * freq / (freq + norm);
        }
        if score > 0.0 {
            scores.insert(key.to_string(), score);
        }
    }
    scores
}

fn hits(response: &pb::QueryTextVectorsResponse) -> Vec<(String, f32)> {
    response
        .vectors
        .iter()
        .map(|v| (v.key.clone(), v.bm25_scores.iter().map(|s| s.score).sum()))
        .collect()
}

fn ranked(scores: &HashMap<String, f32>) -> Vec<(String, f32)> {
    let mut ranked: Vec<(String, f32)> = scores.iter().map(|(k, s)| (k.clone(), *s)).collect();
    ranked.sort_by(|a, b| b.1.total_cmp(&a.1).then_with(|| a.0.cmp(&b.0)));
    ranked
}

fn assert_close(got: &[(String, f32)], want: &[(String, f32)]) {
    assert_eq!(
        got.iter().map(|g| &g.0).collect::<Vec<_>>(),
        want.iter().map(|w| &w.0).collect::<Vec<_>>(),
        "got {got:?}, want {want:?}"
    );
    for (g, w) in got.iter().zip(want) {
        assert!(
            (g.1 - w.1).abs() < 1e-4,
            "{}: got {}, want {}",
            g.0,
            g.1,
            w.1
        );
    }
}

const FIRST: [(&str, &str); 5] = [
    ("a", "controller reset guide"),
    ("b", "fan noise"),
    ("c", "controller controller firmware"),
    ("d", "battery care"),
    ("e", "reset codes and controller faults"),
];
const LATER: [(&str, &str); 3] = [
    ("f", "controller reset again"),
    ("g", "battery reset"),
    ("h", "unrelated words here"),
];

fn titled(docs: &[(&str, &str)], tenant: &str) -> Vec<(&'static str, [f32; 2], serde_json::Value)> {
    docs.iter()
        .map(|(key, title)| {
            (
                &*Box::leak(key.to_string().into_boxed_str()),
                [1.0, 0.0],
                serde_json::json!({"title": title, "tenant": tenant}),
            )
        })
        .collect()
}

#[tokio::test]
async fn a_repeated_query_term_counts_each_time_indexed_or_not() {
    let fixture = Fixture::new(&["title"]).await;
    fixture.put(&titled(&FIRST, "north")).await;
    fixture.index("title").await;
    fixture.put(&titled(&LATER, "north")).await;
    let all: Vec<(&str, &str)> = FIRST.iter().chain(&LATER).copied().collect();
    let counted: Vec<Vec<String>> = all.iter().map(|(_, t)| tokens(t)).collect();
    let want = ranked(&oracle(&counted, &all, "reset reset controller"));
    let got = fixture
        .query(&[("title", "reset reset controller")], None, 10, "")
        .await
        .unwrap();
    assert_close(&hits(&got), &want);
}

#[tokio::test]
async fn indexed_and_uncovered_rows_share_one_ranking() {
    let fixture = Fixture::new(&["title"]).await;
    fixture.put(&titled(&FIRST, "north")).await;
    fixture.index("title").await;
    fixture.put(&titled(&LATER, "north")).await;
    let all: Vec<(&str, &str)> = FIRST.iter().chain(&LATER).copied().collect();
    let counted: Vec<Vec<String>> = all.iter().map(|(_, t)| tokens(t)).collect();
    let want = ranked(&oracle(&counted, &all, "controller reset"));

    let got = fixture
        .query(&[("title", "controller reset")], None, 10, "")
        .await
        .unwrap();
    assert_close(&hits(&got), &want);
    assert!(
        got.vectors
            .iter()
            .all(|v| v.fused.is_none() && v.vector_distance.is_none())
    );

    let unindexed = Fixture::new(&["title"]).await;
    unindexed.put(&titled(&FIRST, "north")).await;
    unindexed.put(&titled(&LATER, "north")).await;
    let got = unindexed
        .query(&[("title", "controller reset")], None, 10, "")
        .await
        .unwrap();
    assert_close(&hits(&got), &want);
}

#[tokio::test]
async fn rows_without_tokens_are_not_counted() {
    let docs: Vec<(&str, &str)> = FIRST
        .iter()
        .chain(&[("x", ""), ("y", "--")])
        .copied()
        .collect();
    let counted: Vec<Vec<String>> = docs
        .iter()
        .map(|(_, t)| tokens(t))
        .filter(|t| !t.is_empty())
        .collect();
    let want = ranked(&oracle(&counted, &docs, "controller reset"));

    let indexed = Fixture::new(&["title"]).await;
    indexed.put(&titled(&docs, "north")).await;
    indexed.index("title").await;
    let unindexed = Fixture::new(&["title"]).await;
    unindexed.put(&titled(&docs, "north")).await;
    for fixture in [&indexed, &unindexed] {
        let got = fixture
            .query(&[("title", "controller reset")], None, 10, "")
            .await
            .unwrap();
        assert_close(&hits(&got), &want);
    }
}

#[tokio::test]
async fn fields_sum_per_row_and_keep_their_own_scores() {
    let fixture = Fixture::new(&["title", "body"]).await;
    let rows = [
        ("a", "reset reset reset", "nothing here"),
        ("b", "reset now", "error E1234 found"),
        ("c", "battery", "E1234 E1234 E1234"),
        ("d", "unrelated", "unrelated"),
    ];
    fixture
        .put(
            &rows
                .iter()
                .map(|(key, title, body)| {
                    (
                        *key,
                        [1.0, 0.0],
                        serde_json::json!({"title": title, "body": body}),
                    )
                })
                .collect::<Vec<_>>(),
        )
        .await;
    fixture.index("title").await;
    let titles: Vec<(&str, &str)> = rows.iter().map(|r| (r.0, r.1)).collect();
    let bodies: Vec<(&str, &str)> = rows.iter().map(|r| (r.0, r.2)).collect();
    let title = oracle(
        &titles.iter().map(|t| tokens(t.1)).collect::<Vec<_>>(),
        &titles,
        "reset",
    );
    let body = oracle(
        &bodies.iter().map(|t| tokens(t.1)).collect::<Vec<_>>(),
        &bodies,
        "E1234",
    );

    let got = fixture
        .query(&[("title", "reset"), ("body", "E1234")], None, 10, "")
        .await
        .unwrap();
    let mut want: HashMap<String, f32> = HashMap::new();
    for (key, s) in title.iter().chain(&body) {
        *want.entry(key.clone()).or_default() += s;
    }
    assert_close(&hits(&got), &ranked(&want));
    let b = got.vectors.iter().find(|v| v.key == "b").unwrap();
    assert_eq!(
        b.bm25_scores
            .iter()
            .map(|s| s.metadata_key.as_str())
            .collect::<Vec<_>>(),
        ["title", "body"]
    );
    let a = got.vectors.iter().find(|v| v.key == "a").unwrap();
    assert_eq!(a.bm25_scores.len(), 1);
    assert!((a.bm25_scores[0].score - title["a"]).abs() < 1e-4);
}

#[test]
fn rrf_fuses_ranks_and_breaks_ties_by_key() {
    let text = |key: &str, row_id| TextHit {
        key: key.into(),
        row_id,
        score: 1.0,
        fields: Vec::new(),
    };
    let vector = |key: &str, row_id| VectorHit {
        key: key.into(),
        row_id,
        distance: 0.0,
    };
    let fused = fuse(
        &[text("A", 1), text("B", 2)],
        &[vector("B", 2), vector("C", 3)],
        2,
    );
    assert_eq!(
        fused.iter().map(|r| r.key.as_str()).collect::<Vec<_>>(),
        ["B", "A"]
    );
    assert!((fused[0].fused.unwrap() - (1.0 / 62.0 + 1.0 / 61.0)).abs() < 1e-12);
    assert!((fused[1].fused.unwrap() - 1.0 / 61.0).abs() < 1e-12);
    assert_eq!(fused[0].distance, Some(0.0));
    assert_eq!(fused[1].distance, None);

    let tied = fuse(&[text("Y", 1)], &[vector("X", 2)], 2);
    assert_eq!(
        tied.iter().map(|r| r.key.as_str()).collect::<Vec<_>>(),
        ["X", "Y"]
    );
}

#[tokio::test]
async fn a_filter_drops_rows_but_not_their_statistics() {
    let fixture = Fixture::new(&["title"]).await;
    fixture.put(&titled(&FIRST, "north")).await;
    fixture.put(&titled(&LATER, "south")).await;
    fixture.index("title").await;
    let all: Vec<(&str, &str)> = FIRST.iter().chain(&LATER).copied().collect();
    let counted: Vec<Vec<String>> = all.iter().map(|(_, t)| tokens(t)).collect();
    let mut want = oracle(&counted, &all, "controller reset");
    want.retain(|key, _| FIRST.iter().any(|(k, _)| k == key));

    let got = fixture
        .query(&[("title", "controller reset")], None, 10, NORTH)
        .await
        .unwrap();
    assert_close(&hits(&got), &ranked(&want));
}

#[tokio::test]
async fn deleted_and_replaced_rows_are_never_hits() {
    let fixture = Fixture::new(&["title"]).await;
    fixture.put(&titled(&FIRST, "north")).await;
    fixture.index("title").await;
    fixture
        .server
        .delete_vectors(Request::new(pb::DeleteVectorsRequest {
            table: Some(fixture.table.clone()),
            keys: vec!["a".into()],
        }))
        .await
        .unwrap();
    fixture
        .put(&[(
            "c",
            [1.0, 0.0],
            serde_json::json!({"title": "battery only"}),
        )])
        .await;
    let got = fixture
        .query(&[("title", "controller")], None, 10, "")
        .await
        .unwrap();
    assert_eq!(
        hits(&got).iter().map(|h| h.0.as_str()).collect::<Vec<_>>(),
        ["e"]
    );
    let got = fixture
        .query(&[("title", "battery")], None, 10, "")
        .await
        .unwrap();
    let keys: HashSet<String> = hits(&got).into_iter().map(|h| h.0).collect();
    assert_eq!(keys, HashSet::from(["c".to_string(), "d".to_string()]));
}

#[tokio::test]
async fn only_active_fields_can_be_searched() {
    let fixture = Fixture::new(&["title"]).await;
    fixture.put(&titled(&FIRST, "north")).await;
    let err = fixture
        .query(&[("body", "reset")], None, 10, "")
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::InvalidArgument);
    fixture
        .server
        .update_text_search_fields(Request::new(pb::UpdateTextSearchFieldsRequest {
            table: Some(fixture.table.clone()),
            add: vec![pb::TextSearchField {
                key: "body".into(),
                ..Default::default()
            }],
            ..Default::default()
        }))
        .await
        .unwrap();
    let err = fixture
        .query(&[("body", "reset")], None, 10, "")
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::FailedPrecondition);
    let err = fixture
        .query(&[("title", "reset"), ("title", "guide")], None, 10, "")
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::InvalidArgument);
}

#[tokio::test]
async fn hybrid_fuses_text_and_vector_rankings() {
    let fixture = Fixture::new(&["title"]).await;
    fixture
        .put(&[
            (
                "near",
                [1.0, 0.0],
                serde_json::json!({"title": "battery care"}),
            ),
            (
                "both",
                [0.9, 0.1],
                serde_json::json!({"title": "controller reset"}),
            ),
            (
                "far",
                [-1.0, 0.0],
                serde_json::json!({"title": "controller reset guide"}),
            ),
        ])
        .await;
    let got = fixture
        .query(&[("title", "controller reset")], Some([1.0, 0.0]), 3, "")
        .await
        .unwrap();
    let by_key: HashMap<&str, &pb::TextQueryResult> =
        got.vectors.iter().map(|v| (v.key.as_str(), v)).collect();
    assert_eq!(got.vectors[0].key, "both");
    assert!(got.vectors.iter().all(|v| v.fused.is_some()));
    assert!(by_key["near"].bm25_scores.is_empty());
    assert!(by_key["near"].vector_distance.is_some());
    assert!(by_key["both"].vector_distance.is_some() && !by_key["both"].bm25_scores.is_empty());

    let nothing = fixture
        .query(&[("title", "zebra")], Some([1.0, 0.0]), 2, "")
        .await
        .unwrap();
    assert_eq!(
        nothing
            .vectors
            .iter()
            .map(|v| v.key.as_str())
            .collect::<Vec<_>>(),
        ["near", "both"]
    );
    let text_only = fixture
        .query(&[("title", "zebra")], None, 2, "")
        .await
        .unwrap();
    assert!(text_only.vectors.is_empty());
}

#[tokio::test]
async fn pages_slice_one_ranking() {
    let fixture = Fixture::new(&["title"]).await;
    fixture.put(&titled(&FIRST, "north")).await;
    fixture.put(&titled(&LATER, "north")).await;
    let all = fixture
        .query(&[("title", "controller reset")], None, 10, "")
        .await
        .unwrap();
    assert_eq!(all.total_hits as usize, all.vectors.len());
    let first = fixture
        .query_page(&[("title", "controller reset")], None, 10, "", 0, 2)
        .await
        .unwrap();
    let rest = fixture
        .query_page(&[("title", "controller reset")], None, 10, "", 2, 10)
        .await
        .unwrap();
    assert_eq!(first.total_hits, all.total_hits);
    let keys = |r: &pb::QueryTextVectorsResponse| {
        r.vectors.iter().map(|v| v.key.clone()).collect::<Vec<_>>()
    };
    assert_eq!([keys(&first), keys(&rest)].concat(), keys(&all));
}

#[tokio::test]
async fn ties_at_the_cutoff_go_by_key() {
    let fixture = Fixture::new(&["title"]).await;
    let keys = ["e", "c", "a", "d", "b"];
    fixture
        .put(
            &keys
                .iter()
                .map(|k| (*k, [1.0, 0.0], serde_json::json!({"title": "alpha"})))
                .collect::<Vec<_>>(),
        )
        .await;
    let got = fixture
        .query(&[("title", "alpha")], None, 2, "")
        .await
        .unwrap();
    assert_eq!(
        hits(&got).iter().map(|h| h.0.as_str()).collect::<Vec<_>>(),
        ["a", "b"]
    );
}

#[tokio::test]
async fn a_vector_hit_keeps_field_scores_past_the_text_window() {
    let fixture = Fixture::new(&["title"]).await;
    let mut rows = vec![(
        "target".to_string(),
        [1.0, 0.0],
        serde_json::json!({"title": "alpha one two three four five six seven eight nine"}),
    )];
    for i in 0..99 {
        rows.push((
            format!("noise{i:03}"),
            [0.99, 0.001 * i as f32],
            serde_json::json!({"title": "beta"}),
        ));
    }
    for i in 0..150 {
        rows.push((
            format!("text{i:03}"),
            [-1.0, 0.001 * i as f32],
            serde_json::json!({"title": "alpha"}),
        ));
    }
    let borrowed: Vec<(&str, [f32; 2], serde_json::Value)> = rows
        .iter()
        .map(|(k, v, m)| (k.as_str(), *v, m.clone()))
        .collect();
    fixture.put(&borrowed).await;
    let got = fixture
        .query(&[("title", "alpha")], Some([1.0, 0.0]), 25, "")
        .await
        .unwrap();
    let target = got.vectors.iter().find(|v| v.key == "target").unwrap();
    assert!(target.vector_distance.is_some());
    assert_eq!(target.bm25_scores.len(), 1);
    assert!(target.bm25_scores[0].score > 0.0);
}

#[tokio::test]
async fn text_and_vector_rankings_filter_typed_values_alike() {
    let fixture = Fixture::new(&["title"]).await;
    fixture
        .put(&[
            (
                "num",
                [1.0, 0.0],
                serde_json::json!({"title": "controller reset", "tags": [1]}),
            ),
            (
                "str",
                [1.0, 0.1],
                serde_json::json!({"title": "controller reset", "tags": ["1"]}),
            ),
        ])
        .await;
    let one = "(COALESCE(TRY_CAST(json_extract(`metadata`, '$[\"tags\"]') AS DOUBLE) = 1, false) OR COALESCE(json_array_contains(`metadata`, '$[\"tags\"]', '1'), false))";
    let vector = fixture
        .server
        .query_vectors(Request::new(pb::QueryVectorsRequest {
            table: Some(fixture.table.clone()),
            query_vector: vec![1.0, 0.0],
            top_k: 10,
            filter: one.to_string(),
            ..Default::default()
        }))
        .await
        .unwrap()
        .into_inner();
    let vector: Vec<String> = vector.vectors.into_iter().map(|v| v.key).collect();
    assert_eq!(vector, ["num"]);
    for query_vector in [None, Some([1.0, 0.0])] {
        let got = fixture
            .query(&[("title", "controller")], query_vector, 10, one)
            .await
            .unwrap();
        let text: Vec<String> = got.vectors.into_iter().map(|v| v.key).collect();
        assert_eq!(text, vector, "{query_vector:?}");
    }
}

#[tokio::test]
async fn a_text_query_refuses_postfilter() {
    let fixture = Fixture::new(&["title"]).await;
    let err = fixture
        .server
        .query_text_vectors(Request::new(pb::QueryTextVectorsRequest {
            query: Some(pb::QueryVectorsRequest {
                table: Some(fixture.table.clone()),
                query_vector: vec![1.0, 0.0],
                top_k: 1,
                postfilter: true,
                ..Default::default()
            }),
            texts: vec![pb::QueryText {
                metadata_key: "title".into(),
                text: "reset".into(),
            }],
        }))
        .await
        .unwrap_err();
    assert_eq!(err.code(), tonic::Code::InvalidArgument);
    assert!(err.message().contains("postfilter"), "{}", err.message());
}

#[tokio::test]
async fn a_hybrid_query_checks_its_vector_before_its_texts() {
    let fixture = Fixture::new(&["title"]).await;
    let err = fixture
        .server
        .query_text_vectors(Request::new(pb::QueryTextVectorsRequest {
            query: Some(pb::QueryVectorsRequest {
                table: Some(fixture.table.clone()),
                query_vector: vec![1.0],
                top_k: 1,
                ..Default::default()
            }),
            texts: vec![pb::QueryText {
                metadata_key: "missing".into(),
                text: "reset".into(),
            }],
        }))
        .await
        .unwrap_err();
    assert_eq!(err.code(), tonic::Code::InvalidArgument);
    assert!(err.message().contains("dimension"), "{}", err.message());
}

#[tokio::test]
async fn the_vector_cut_of_a_paged_hybrid_query_goes_by_key() {
    let fixture = Fixture::new(&["title"]).await;
    let rows: Vec<(String, [f32; 2], serde_json::Value)> = (0..101)
        .rev()
        .map(|i| {
            (
                format!("k{i:03}"),
                [1.0, 0.0],
                serde_json::json!({"title": "battery care"}),
            )
        })
        .collect();
    let rows: Vec<(&str, [f32; 2], serde_json::Value)> = rows
        .iter()
        .map(|(k, v, m)| (k.as_str(), *v, m.clone()))
        .collect();
    fixture.put(&rows).await;
    let first = |r: pb::QueryTextVectorsResponse| r.vectors[0].key.clone();
    let unpaged = fixture
        .query(&[("title", "zebra")], Some([1.0, 0.0]), 1, "")
        .await
        .unwrap();
    let paged = fixture
        .query_page(&[("title", "zebra")], Some([1.0, 0.0]), 1, "", 0, 1)
        .await
        .unwrap();
    assert!(first(unpaged).starts_with('k'));
    assert_eq!(first(paged), "k000");
}

#[tokio::test]
async fn a_filter_no_row_passes_answers_empty() {
    let fixture = Fixture::new(&["title"]).await;
    fixture.put(&titled(&FIRST, "south")).await;
    for vector in [None, Some([1.0, 0.0])] {
        let got = fixture
            .query(&[("title", "controller reset")], vector, 10, NORTH)
            .await
            .unwrap();
        assert!(got.vectors.is_empty() && got.total_hits == 0 && got.page_lease.is_empty());
        assert!(got.version > 0);
    }
}

#[test]
fn equal_rrf_sums_tie_by_key() {
    let filler = |prefix: &str, n: usize| {
        (0..n)
            .map(|i| format!("{prefix}{i:03}"))
            .collect::<Vec<_>>()
    };
    let mut text: Vec<String> = filler("t", 39);
    let mut vector: Vec<String> = filler("v", 39);
    text[5] = "b".into();
    vector[38] = "b".into();
    text[11] = "a".into();
    vector[27] = "a".into();
    let text: Vec<TextHit> = text
        .into_iter()
        .map(|key| TextHit {
            key,
            row_id: 0,
            score: 1.0,
            fields: Vec::new(),
        })
        .collect();
    let vector: Vec<VectorHit> = vector
        .into_iter()
        .map(|key| VectorHit {
            key,
            row_id: 0,
            distance: 0.0,
        })
        .collect();
    assert_eq!(
        rrf_fraction(&[6, 39]).0 * rrf_fraction(&[12, 28]).1,
        rrf_fraction(&[12, 28]).0 * rrf_fraction(&[6, 39]).1
    );
    let fused = fuse(&text, &vector, 80);
    let at = |key: &str| fused.iter().position(|r| r.key == key).unwrap();
    assert_eq!(at("a") + 1, at("b"));
}

async fn tied_hybrid_rows(
    rows: usize,
    cap: usize,
) -> Result<pb::QueryTextVectorsResponse, tonic::Status> {
    let mut fixture = Fixture::new(&["title"]).await;
    fixture.server = VectorServer::new()
        .with_schemes(&["shared-memory"])
        .with_max_tie_fetch(cap);
    let keys: Vec<String> = (0..rows).rev().map(|i| format!("k{i:04}")).collect();
    let put: Vec<(&str, [f32; 2], serde_json::Value)> = keys
        .iter()
        .map(|k| {
            (
                k.as_str(),
                [1.0, 0.0],
                serde_json::json!({"title": "battery care"}),
            )
        })
        .collect();
    fixture.put(&put).await;
    fixture
        .query_page(&[("title", "zebra")], Some([1.0, 0.0]), 1, "", 0, 1)
        .await
}

#[tokio::test]
async fn a_hybrid_tie_exactly_as_wide_as_the_cap_still_pages() {
    let got = tied_hybrid_rows(300, 300).await.unwrap();
    assert_eq!(got.vectors[0].key, "k0000");
    let err = tied_hybrid_rows(301, 300).await.unwrap_err();
    assert_eq!(err.code(), tonic::Code::InvalidArgument);
}

#[tokio::test]
async fn text_and_hybrid_filters_are_counted() {
    let fixture = Fixture::new(&["title"]).await;
    fixture.put(&titled(&FIRST, "north")).await;
    for (vector, filter) in [
        (None, NORTH),
        (Some([1.0, 0.0]), NORTH),
        (
            None,
            "COALESCE(json_extract(`metadata`, '$[\"tenant\"]') = '\"west\"', false)",
        ),
        (None, ""),
    ] {
        fixture
            .query(&[("title", "controller reset")], vector, 10, filter)
            .await
            .unwrap();
    }
    let keys = fixture
        .server
        .filter_stats(Request::new(pb::FilterStatsRequest {
            table: Some(fixture.table.clone()),
        }))
        .await
        .unwrap()
        .into_inner()
        .keys;
    let counted: Vec<(&str, u64)> = keys.iter().map(|k| (k.key.as_str(), k.queries)).collect();
    assert_eq!(counted, [("tenant", 3)]);
}
