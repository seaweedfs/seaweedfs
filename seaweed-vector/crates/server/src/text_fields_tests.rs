//! Text-search fields through the engine's RPCs: columns made at create,
//! filled by writes, reported and changed as one checked update.

use std::sync::Arc;

use arrow_array::{Array, ListArray, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema};
use futures::TryStreamExt;
use lance::Dataset;
use tonic::{Code, Request};
use weed_lance_worker::metadata_index::{self, State};
use weed_lance_worker::text_index;

use crate::pb::vector::{self as pb, vector_service_server::VectorService};
use crate::service::{VectorServer, json_to_struct};

struct Fixture {
    server: VectorServer,
    table: pb::Table,
}

fn field(key: &str, language: &str) -> pb::TextSearchField {
    pb::TextSearchField {
        key: key.into(),
        language: language.into(),
        ..Default::default()
    }
}

impl Fixture {
    async fn new(fields: Vec<pb::TextSearchField>) -> Result<Self, tonic::Status> {
        let bucket = format!(
            "ts-{:x}",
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
                text_search_fields: fields,
                ..Default::default()
            }))
            .await?;
        Ok(fixture)
    }

    async fn put(&self, rows: &[(&str, serde_json::Value)]) {
        let vectors = rows
            .iter()
            .map(|(key, meta)| pb::Vector {
                key: key.to_string(),
                data: vec![1.0, 0.0],
                metadata: meta.as_object().cloned().map(json_to_struct),
            })
            .collect();
        self.server
            .put_vectors(Request::new(pb::PutVectorsRequest {
                table: Some(self.table.clone()),
                vectors,
            }))
            .await
            .unwrap();
    }

    async fn fields(&self) -> Vec<(String, String, String)> {
        self.server
            .text_search_fields(Request::new(pb::TextSearchFieldsRequest {
                table: Some(self.table.clone()),
            }))
            .await
            .unwrap()
            .into_inner()
            .fields
            .into_iter()
            .map(|f| (f.key, f.language, f.status))
            .collect()
    }

    async fn update(
        &self,
        add: Vec<pb::TextSearchField>,
        delete: &[&str],
    ) -> Result<(), tonic::Status> {
        self.server
            .update_text_search_fields(Request::new(pb::UpdateTextSearchFieldsRequest {
                table: Some(self.table.clone()),
                add,
                delete: delete.iter().map(|k| k.to_string()).collect(),
            }))
            .await
            .map(|_| ())
    }

    async fn dataset(&self) -> Dataset {
        Dataset::open(&self.table.location).await.unwrap()
    }
}

/// The strings each key's row holds in `column`.
async fn column_values(dataset: &Dataset, column: &str) -> Vec<(String, Vec<String>)> {
    let mut scanner = dataset.scan();
    scanner.project(&["key", column]).unwrap();
    let batches: Vec<RecordBatch> = scanner
        .try_into_stream()
        .await
        .unwrap()
        .try_collect()
        .await
        .unwrap();
    let mut rows = Vec::new();
    for batch in batches {
        let keys = batch
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        let lists = batch
            .column(1)
            .as_any()
            .downcast_ref::<ListArray>()
            .unwrap();
        for i in 0..batch.num_rows() {
            let values = lists.value(i);
            let values = values.as_any().downcast_ref::<StringArray>().unwrap();
            rows.push((
                keys.value(i).to_string(),
                values
                    .iter()
                    .map(|v| v.unwrap_or_default().to_string())
                    .collect(),
            ));
        }
    }
    rows.sort();
    rows
}

fn s(v: &str) -> String {
    v.to_string()
}

#[tokio::test]
async fn created_fields_are_active_and_filled_by_writes() {
    let fixture = Fixture::new(vec![field("title", "en"), field("tags", "")])
        .await
        .unwrap();
    assert_eq!(
        fixture.fields().await,
        [
            (s("title"), s("en"), s("ACTIVE")),
            (s("tags"), s(""), s("ACTIVE"))
        ]
    );
    fixture
        .put(&[
            (
                "a",
                serde_json::json!({"title": "Controller reset", "tags": ["x", "y"]}),
            ),
            ("b", serde_json::json!({"title": 7})),
            ("c", serde_json::json!({})),
        ])
        .await;
    let dataset = fixture.dataset().await;
    let columns = text_index::columns(&Schema::from(dataset.schema()));
    assert_eq!(columns.len(), 2);
    let title = columns.iter().find(|f| f.key == "title").unwrap();
    assert_eq!(title.state, Some(State::Ready));
    assert_eq!(
        column_values(&dataset, title.column.as_deref().unwrap()).await,
        [
            (s("a"), vec![s("Controller reset")]),
            (s("b"), vec![]),
            (s("c"), vec![])
        ]
    );
    let tags = columns.iter().find(|f| f.key == "tags").unwrap();
    assert_eq!(
        column_values(&dataset, tags.column.as_deref().unwrap()).await[0],
        (s("a"), vec![s("x"), s("y")])
    );
    assert!(metadata_index::keys_of(&dataset).is_empty());
}

#[tokio::test]
async fn create_checks_fields_and_replays() {
    for bad in [
        vec![field("a", "ja")],
        vec![field("a", ""), field("a", "en")],
        vec![field("", "")],
    ] {
        let err = Fixture::new(bad).await.err().unwrap();
        assert_eq!(err.code(), Code::InvalidArgument);
    }
    let fixture = Fixture::new(vec![field("title", "")]).await.unwrap();
    let again = |fields| {
        fixture
            .server
            .create_index(Request::new(pb::CreateIndexRequest {
                table: Some(fixture.table.clone()),
                dimension: 2,
                distance_metric: pb::DistanceMetric::L2 as i32,
                text_search_fields: fields,
                ..Default::default()
            }))
    };
    again(vec![field("title", "")]).await.unwrap();
    assert_eq!(
        again(vec![field("title", "en")]).await.unwrap_err().code(),
        Code::AlreadyExists
    );
    assert_eq!(again(vec![]).await.unwrap_err().code(), Code::AlreadyExists);
}

#[tokio::test]
async fn updates_request_fields_and_refuse_while_one_builds() {
    let fixture = Fixture::new(vec![field("title", "")]).await.unwrap();
    fixture
        .update(vec![field("body", "fr")], &[])
        .await
        .unwrap();
    assert_eq!(
        fixture.fields().await,
        [
            (s("body"), s("fr"), s("BUILDING")),
            (s("title"), s(""), s("ACTIVE"))
        ]
    );
    let busy = fixture.update(vec![field("x", "")], &[]).await.unwrap_err();
    assert_eq!(busy.code(), Code::Aborted);
    assert_eq!(
        fixture.update(vec![], &["title"]).await.unwrap_err().code(),
        Code::Aborted
    );
}

#[tokio::test]
async fn deleting_a_field_stops_it_at_once() {
    let fixture = Fixture::new(vec![field("title", ""), field("body", "")])
        .await
        .unwrap();
    for (add, delete, code) in [
        (vec![field("title", "")], vec![], Code::InvalidArgument),
        (vec![], vec!["nope"], Code::InvalidArgument),
        (vec![field("a", "")], vec!["title"], Code::InvalidArgument),
        (vec![field("a", "zh")], vec![], Code::InvalidArgument),
    ] {
        assert_eq!(fixture.update(add, &delete).await.unwrap_err().code(), code);
    }
    fixture.update(vec![], &["title"]).await.unwrap();
    assert_eq!(fixture.fields().await, [(s("body"), s(""), s("ACTIVE"))]);
    let column = text_index::columns(&Schema::from(fixture.dataset().await.schema()))
        .into_iter()
        .find(|f| f.key == "title")
        .unwrap();
    assert_eq!(column.state, Some(State::Off));
    assert_eq!(
        fixture
            .update(vec![field("x", "")], &[])
            .await
            .unwrap_err()
            .code(),
        Code::Aborted
    );
}

/// An engine refuses to write a table holding a column it cannot derive;
/// that is what keeps an engine older than text-search fields, which does not
/// know their columns, from writing a table that has them.
#[tokio::test]
async fn a_write_refuses_a_column_it_cannot_derive() {
    let fixture = Fixture::new(vec![]).await.unwrap();
    let mut dataset = fixture.dataset().await;
    let unknown = Arc::new(Schema::new(vec![Field::new(
        "_zz_0",
        DataType::List(Arc::new(Field::new("item", DataType::Utf8, true))),
        true,
    )]));
    dataset
        .add_columns(
            lance::dataset::NewColumnTransform::AllNulls(unknown),
            None,
            None,
        )
        .await
        .unwrap();
    let err = fixture
        .server
        .put_vectors(Request::new(pb::PutVectorsRequest {
            table: Some(fixture.table.clone()),
            vectors: vec![pb::Vector {
                key: "a".into(),
                data: vec![1.0, 0.0],
                metadata: None,
            }],
        }))
        .await
        .unwrap_err();
    assert!(err.message().contains("cannot fill"), "{err:?}");
}
