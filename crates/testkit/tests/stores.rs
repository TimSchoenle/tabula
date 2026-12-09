//! The store conformance suite, run on the in-memory store.

mod jobs {
    tabula_testkit::job_store_conformance!(tabula_testkit::memory::MemoryStore::default());
}

mod restrictions {
    tabula_testkit::restriction_store_conformance!(tabula_testkit::memory::MemoryStore::default());
}

mod blob_records {
    tabula_testkit::blob_record_conformance!(tabula_testkit::memory::MemoryStore::default());
}

mod audit {
    tabula_testkit::audit_store_conformance!(tabula_testkit::memory::MemoryStore::default());
}

mod outbox {
    tabula_testkit::event_outbox_conformance!(tabula_testkit::memory::MemoryStore::default());
}

mod catalog {
    tabula_testkit::section_catalog_conformance!(tabula_testkit::memory::MemoryStore::default());
}

mod holds {
    tabula_testkit::legal_hold_conformance!(tabula_testkit::memory::MemoryStore::default());
}

mod rectifications {
    tabula_testkit::rectification_conformance!(tabula_testkit::memory::MemoryStore::default());
}

mod memory_blobs {
    tabula_testkit::blob_store_conformance!((tabula_testkit::memory::MemoryBlobStore::new(), ()));
}

mod placement {
    use std::sync::Arc;

    use tabula_core::{
        BlobClass, BlobError, BlobKey, BlobStore, BlobStores, InvalidStores, JobId, PlaceRequest,
        Single, StoreId,
    };
    use tabula_testkit::blobs::body;
    use tabula_testkit::memory::MemoryBlobStore;

    fn id(value: &str) -> StoreId {
        StoreId::new(value).expect("id")
    }

    fn two() -> (Arc<MemoryBlobStore>, Arc<MemoryBlobStore>, BlobStores) {
        let (a, b) = (
            Arc::new(MemoryBlobStore::new()),
            Arc::new(MemoryBlobStore::new()),
        );
        let stores = BlobStores::new(
            [
                (id("a"), Arc::clone(&a) as Arc<dyn BlobStore>),
                (id("b"), Arc::clone(&b) as Arc<dyn BlobStore>),
            ],
            Arc::new(Single(id("b"))),
        )
        .expect("stores");
        (a, b, stores)
    }

    #[test]
    fn a_set_of_stores_needs_distinct_ids_and_at_least_one() {
        let store = || Arc::new(MemoryBlobStore::new()) as Arc<dyn BlobStore>;
        let empty = BlobStores::new(Vec::new(), Arc::new(Single(id("a"))));
        assert_eq!(empty.err(), Some(InvalidStores::Empty));
        let twice = BlobStores::new(
            [(id("a"), store()), (id("a"), store())],
            Arc::new(Single(id("a"))),
        );
        assert_eq!(twice.err(), Some(InvalidStores::Duplicate(id("a"))));
        let shared = store();
        let aliased = BlobStores::new(
            [(id("a"), Arc::clone(&shared)), (id("b"), shared)],
            Arc::new(Single(id("a"))),
        );
        assert_eq!(aliased.err(), Some(InvalidStores::Shared(id("a"), id("b"))));
    }

    #[test]
    fn placement_picks_a_configured_store_or_fails() {
        let (_, _, stores) = two();
        let request = PlaceRequest::new(BlobClass::Part, JobId::new());
        let (picked, _) = stores.place(&request).expect("placed");
        assert_eq!(picked, id("b"));
        assert!(stores.get(&id("a")).is_ok());
        assert!(matches!(stores.get(&id("c")), Err(BlobError::UnknownStore(s)) if s == "c"));
        assert!(matches!(
            stores.get_str("Not An Id"),
            Err(BlobError::UnknownStore(_))
        ));

        let astray = BlobStores::new(
            [(
                id("a"),
                Arc::new(MemoryBlobStore::new()) as Arc<dyn BlobStore>,
            )],
            Arc::new(Single(id("gone"))),
        )
        .expect("stores");
        assert!(matches!(astray.place(&request), Err(BlobError::UnknownStore(s)) if s == "gone"));
    }

    #[tokio::test]
    async fn a_prefix_is_deleted_in_every_store() {
        let (a, b, stores) = two();
        let key = BlobKey::new("jobs/j/x").expect("key");
        a.put_stream(&key, body(b"1")).await.expect("put");
        b.put_stream(&key, body(b"1")).await.expect("put");
        let prefix = BlobKey::new("jobs/j").expect("prefix");
        assert_eq!(stores.delete_prefix(&prefix).await.expect("delete"), 2);
        assert_eq!(a.head(&key).await.expect("head"), None);
        assert_eq!(b.head(&key).await.expect("head"), None);
    }

    #[test]
    fn a_single_store_is_the_default_store() {
        let stores = BlobStores::from(Arc::new(MemoryBlobStore::new()));
        let ids: Vec<&StoreId> = stores.iter().map(|(id, _)| id).collect();
        assert_eq!(ids, vec![&StoreId::default_store()]);
        assert!(format!("{stores:?}").contains("default"));
    }
}
