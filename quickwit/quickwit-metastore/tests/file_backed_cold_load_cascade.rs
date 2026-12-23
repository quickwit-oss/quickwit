//! Regression test for #6840. A lazy index load must let an unrelated read proceed past a writer
//! and must discard the loaded metadata if the index was deleted during the load.

use std::path::Path;
use std::sync::{Arc, mpsc};
use std::time::Duration;

use quickwit_common::uri::Uri;
use quickwit_config::IndexConfig;
use quickwit_metastore::{
    CreateIndexRequestExt, FileBackedMetastore, SplitMetadata, StageSplitsRequestExt,
};
use quickwit_proto::metastore::{
    CreateIndexRequest, DeleteIndexRequest, EntityKind, IndexMetadataRequest, MetastoreError,
    MetastoreService, StageSplitsRequest,
};
use quickwit_proto::types::IndexUid;
use quickwit_storage::{MockStorage, RamStorage, Storage};
use tokio::sync::oneshot;
use tokio::time::timeout;

async fn seed_index(metastore: &FileBackedMetastore, index_id: &str) -> IndexUid {
    let index_config = IndexConfig::for_test(index_id, &format!("ram:///indexes/{index_id}"));
    let create_index_request = CreateIndexRequest::try_from_index_config(&index_config).unwrap();
    metastore
        .create_index(create_index_request)
        .await
        .unwrap()
        .index_uid
        .expect("create_index response must carry the index uid")
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cold_index_load_allows_concurrent_delete_and_unrelated_read() {
    let ram_storage = RamStorage::default();
    let seeding_metastore = FileBackedMetastore::try_new(Arc::new(ram_storage.clone()), None)
        .await
        .unwrap();
    let cold_uid = seed_index(&seeding_metastore, "index-cold").await;
    let warm_uid = seed_index(&seeding_metastore, "index-warm").await;

    let manifest_path = Path::new("manifest.json");
    let cold_path = Path::new("index-cold/metastore.json");
    let warm_path = Path::new("index-warm/metastore.json");
    let manifest_bytes = ram_storage.get_all(manifest_path).await.unwrap();
    let cold_bytes = ram_storage.get_all(cold_path).await.unwrap();
    let warm_bytes = ram_storage.get_all(warm_path).await.unwrap();

    let (load_started_tx, load_started_rx) = oneshot::channel();
    let (release_load_tx, release_load_rx) = mpsc::channel();
    let mut cold_load_gate = Some((load_started_tx, release_load_rx));
    let mut mock_storage = MockStorage::default();
    mock_storage
        .expect_uri()
        .return_const(Uri::for_test("ram:///"));
    mock_storage
        .expect_exists()
        .returning(move |path| Ok(path == manifest_path || path == cold_path));
    mock_storage.expect_get_all().returning(move |path| {
        if path == manifest_path {
            return Ok(manifest_bytes.clone());
        }
        if path == warm_path {
            return Ok(warm_bytes.clone());
        }
        assert_eq!(path, cold_path);
        let (load_started_tx, release_load_rx) = cold_load_gate.take().unwrap();
        load_started_tx.send(()).unwrap();
        release_load_rx.recv().unwrap();
        Ok(cold_bytes.clone())
    });
    mock_storage.expect_put().returning(|_, _| Ok(()));
    mock_storage
        .expect_delete()
        .withf(move |path| path == cold_path)
        .once()
        .returning(|_| Ok(()));

    let metastore = FileBackedMetastore::try_new(Arc::new(mock_storage), None)
        .await
        .unwrap();
    metastore
        .index_metadata(IndexMetadataRequest::for_index_uid(warm_uid.clone()))
        .await
        .unwrap();

    let split_metadata = SplitMetadata {
        split_id: "test-split".into(),
        index_uid: cold_uid.clone(),
        ..Default::default()
    };
    let stage_request =
        StageSplitsRequest::try_from_split_metadata(cold_uid.clone(), &split_metadata).unwrap();
    let metastore_writer = metastore.clone();
    let stage_task =
        tokio::spawn(async move { metastore_writer.stage_splits(stage_request).await });
    timeout(Duration::from_secs(5), load_started_rx)
        .await
        .expect("cold index load should start")
        .unwrap();

    let delete_request = DeleteIndexRequest {
        index_uid: Some(cold_uid.clone()),
    };
    let progress = timeout(Duration::from_secs(5), async {
        tokio::try_join!(
            biased;
            metastore.delete_index(delete_request),
            metastore.index_metadata(IndexMetadataRequest::for_index_uid(warm_uid)),
        )
    })
    .await;
    release_load_tx.send(()).unwrap();
    progress
        .expect("the delete and unrelated read should finish while the cold load is gated")
        .unwrap();

    let stage_result = timeout(Duration::from_secs(5), stage_task)
        .await
        .expect("the cold load should finish after being released")
        .unwrap();
    assert!(
        matches!(
            stage_result,
            Err(MetastoreError::NotFound(EntityKind::Index { ref index_id }))
                if index_id == &cold_uid.index_id
        ),
        "staging splits should fail after the index was deleted, got {stage_result:?}"
    );
}
