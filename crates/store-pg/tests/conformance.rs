//! The store conformance suite from `tabula-testkit`, run on Postgres. Needs Docker, or the
//! server `TABULA_TEST_DATABASE_URL` names.
#![cfg(feature = "integration")]

mod support;

use tabula_store_pg::{PgJobStore, PgStoreConfig};

async fn store() -> PgJobStore {
    PgJobStore::new(support::fresh_pool().await, PgStoreConfig::default())
}

mod jobs {
    use super::store;

    tabula_testkit::job_store_conformance!(store().await);
}

mod restrictions {
    use super::store;

    tabula_testkit::restriction_store_conformance!(store().await);
}

mod blob_records {
    use super::store;

    tabula_testkit::blob_record_conformance!(store().await);
}

mod audit {
    use super::store;

    tabula_testkit::audit_store_conformance!(store().await);
}

mod outbox {
    use super::store;

    tabula_testkit::event_outbox_conformance!(store().await);
}

mod catalog {
    use super::store;

    tabula_testkit::section_catalog_conformance!(store().await);
}

mod holds {
    use super::store;

    tabula_testkit::legal_hold_conformance!(store().await);
}

mod rectifications {
    use super::store;

    tabula_testkit::rectification_conformance!(store().await);
}
