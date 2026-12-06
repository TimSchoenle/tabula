//! The store conformance suite, run on the in-memory store.

mod jobs {
    tabula_testkit::job_store_conformance!(tabula_testkit::memory::MemoryStore::default());
}

mod restrictions {
    tabula_testkit::restriction_store_conformance!(tabula_testkit::memory::MemoryStore::default());
}
