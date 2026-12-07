//! The three erase shapes through `ApiEraser`.

use std::sync::{Arc, Mutex};
use std::time::Duration;

use http::{Method, header};
use serde_json::json;
use tabula_core::{SectionEraser, SectionErrorKind};
use tabula_http::mock::{self, MockTransport};
use tabula_http::{ApiEraser, EraseShape, JobState};

use crate::common::{Fixture, api_client, settings};

fn customer(client: &tabula_http::ApiClient, method: Method) -> tabula_http::ApiRequest {
    client
        .request(method, "customers/cus_1", "/customers/{id}")
        .expect("request")
}

#[tokio::test]
async fn deletes_synchronously_and_verifies_by_lookup() {
    let deleted = Arc::new(Mutex::new(false));
    let state = Arc::clone(&deleted);
    let transport = MockTransport::new(move |request| {
        let mut deleted = state.lock().expect("unpoisoned");
        Ok(match (request.method().clone(), *deleted) {
            (Method::DELETE, false) => {
                *deleted = true;
                mock::status(204)
            }
            (Method::DELETE | Method::GET, true) => mock::status(404),
            (Method::GET, false) => mock::json(200, &json!({ "id": "cus_1" })),
            _ => mock::status(405),
        })
    });
    let client = api_client(settings(), &transport);
    let eraser = ApiEraser::new(
        client,
        EraseShape::delete(
            |client, _cx| Ok(customer(client, Method::DELETE)),
            |client, _cx| Ok(customer(client, Method::GET)),
            None,
        ),
    );
    let fixture = Fixture::new();
    assert_eq!(eraser.name(), "billing");
    assert!(
        !eraser
            .verify_erased(&fixture.erase(1))
            .await
            .expect("looked up")
    );
    assert_eq!(
        eraser
            .erase(&fixture.erase(1), &fixture.partition)
            .await
            .expect("deleted"),
        0
    );
    // A replay after a lost lease finds the record gone, and that is not an error.
    eraser
        .erase(&fixture.erase(2), &fixture.partition)
        .await
        .expect("replayed");
    assert!(
        eraser
            .verify_erased(&fixture.erase(2))
            .await
            .expect("looked up")
    );
}

#[tokio::test]
async fn deletes_by_query_until_the_list_is_empty() {
    let remaining = Arc::new(Mutex::new(vec!["a", "b", "c"]));
    let state = Arc::clone(&remaining);
    let transport = MockTransport::new(move |request| {
        let mut remaining = state.lock().expect("unpoisoned");
        Ok(if request.method() == Method::GET {
            let page: Vec<_> = remaining
                .iter()
                .take(2)
                .map(|id| json!({ "id": id }))
                .collect();
            mock::json(200, &json!({ "data": page }))
        } else {
            let id = request
                .uri()
                .path()
                .rsplit('/')
                .next()
                .unwrap_or_default()
                .to_owned();
            remaining.retain(|candidate| *candidate != id);
            mock::status(204)
        })
    });
    let client = api_client(settings(), &transport);
    let eraser = ApiEraser::new(
        client,
        EraseShape::by_query(
            |client, _cx| {
                client.request(Method::GET, "contacts?owner=cus_1", "/contacts?owner={id}")
            },
            "/data",
            "/id",
            |client, _cx, id| {
                client.request(Method::DELETE, &format!("contacts/{id}"), "/contacts/{id}")
            },
        ),
    );
    let fixture = Fixture::new();
    let cx = fixture.erase(1);
    let mut rounds = Vec::new();
    loop {
        let count = eraser.erase(&cx, &fixture.partition).await.expect("erased");
        rounds.push(count);
        if count == 0 {
            break;
        }
    }
    assert_eq!(rounds, vec![2, 1, 0]);
    assert!(eraser.verify_erased(&cx).await.expect("listed"));
}

#[tokio::test]
async fn starts_a_job_once_and_defers_until_it_is_done() {
    let polls = Arc::new(Mutex::new(0_u32));
    let count = Arc::clone(&polls);
    let transport = MockTransport::new(move |request| {
        Ok(if request.method() == Method::POST {
            mock::json(202, &json!({ "job": "j1" }))
        } else {
            let mut polls = count.lock().expect("unpoisoned");
            *polls += 1;
            let state = if *polls < 2 { "pending" } else { "done" };
            mock::json(200, &json!({ "state": state }))
        })
    });
    let client = api_client(settings(), &transport);
    let eraser = ApiEraser::new(
        client,
        EraseShape::job(
            |client, _cx| client.request(Method::POST, "erasures?customer=cus_1", "/erasures"),
            |client, _cx| client.request(Method::GET, "erasures?customer=cus_1", "/erasures"),
            |response| match response.json()?["state"].as_str() {
                Some("done") => Ok(JobState::Done),
                Some("failed") => Ok(JobState::Failed),
                _ => Ok(JobState::Pending),
            },
            Duration::from_mins(10),
        ),
    );
    let fixture = Fixture::new();
    // The first attempt starts the job and finds it pending: the task is deferred, so erasers
    // that run after this section wait.
    let pending = eraser
        .erase(&fixture.erase(1), &fixture.partition)
        .await
        .expect_err("still running");
    assert_eq!(pending.kind, SectionErrorKind::NotReady);
    assert_eq!(pending.retry_after, Some(Duration::from_mins(10)));
    // The deferred task starts again under the same key and finds the job done.
    assert_eq!(
        eraser
            .erase(&fixture.erase(1), &fixture.partition)
            .await
            .expect("done"),
        0
    );
    let keys: Vec<_> = transport
        .requests()
        .iter()
        .filter(|request| request.method() == Method::POST)
        .map(|request| request.headers()["idempotency-key"].clone())
        .collect();
    assert_eq!(keys.len(), 2);
    assert_eq!(keys[0], keys[1], "a replay must reuse the key");
    assert_eq!(
        keys[0].to_str().expect("ascii"),
        format!("tabula-{}-billing", fixture.job)
    );
    assert!(eraser.verify_erased(&fixture.erase(1)).await.expect("done"));
}

fn job_shape() -> EraseShape {
    EraseShape::job(
        |client, _cx| client.request(Method::POST, "erasures?customer=cus_1", "/erasures"),
        |client, _cx| client.request(Method::GET, "erasures?customer=cus_1", "/erasures"),
        |_response| Ok(JobState::Done),
        Duration::from_mins(10),
    )
}

#[tokio::test]
async fn refuses_to_start_a_job_that_a_replay_could_start_twice() {
    let transport = MockTransport::new(|_| Ok(mock::json(200, &json!({}))));
    let fixture = Fixture::new();
    let unkeyed = || settings().with_idempotency_header(None);

    let eraser = ApiEraser::new(api_client(unkeyed(), &transport), job_shape());
    let refused = eraser
        .erase(&fixture.erase(1), &fixture.partition)
        .await
        .expect_err("no replay protection");
    assert_eq!(refused.kind, SectionErrorKind::Permanent);
    assert!(transport.requests().is_empty(), "nothing was sent");

    let eraser = ApiEraser::new(
        api_client(unkeyed(), &transport),
        job_shape().replay_safe_start(),
    );
    assert_eq!(
        eraser
            .erase(&fixture.erase(1), &fixture.partition)
            .await
            .expect("the processor deduplicates"),
        0
    );
}

#[tokio::test]
async fn retries_a_page_whose_records_are_all_already_gone() {
    let transport = MockTransport::new(|request| {
        Ok(if request.method() == Method::GET {
            mock::json(200, &json!({ "data": [{ "id": "stale" }] }))
        } else {
            mock::status(404)
        })
    });
    let eraser = ApiEraser::new(
        api_client(settings(), &transport),
        EraseShape::by_query(
            |client, _cx| client.request(Method::GET, "contacts?owner=cus_1", "/contacts"),
            "/data",
            "/id",
            |client, _cx, id| {
                client.request(Method::DELETE, &format!("contacts/{id}"), "/contacts/{id}")
            },
        ),
    );
    let fixture = Fixture::new();
    let lagging = eraser
        .erase(&fixture.erase(1), &fixture.partition)
        .await
        .expect_err("a lagging list is not the end");
    assert_eq!(lagging.kind, SectionErrorKind::Transient);
}

#[tokio::test]
async fn honours_retry_after_while_pending_and_fails_a_failed_job() {
    let transport = MockTransport::new(|request| {
        Ok(if request.uri().query() == Some("customer=late") {
            let mut response = mock::json(200, &json!({ "state": "pending" }));
            response
                .headers_mut()
                .insert(header::RETRY_AFTER, "3600".parse().expect("valid"));
            response
        } else {
            mock::json(200, &json!({ "state": "failed" }))
        })
    });
    let client = api_client(settings(), &transport);
    let state = |response: &tabula_http::ApiResponse| match response.json()?["state"].as_str() {
        Some("failed") => Ok(JobState::Failed),
        _ => Ok(JobState::Pending),
    };
    let fixture = Fixture::new();
    let pending = tabula_http::erase::poll_job(
        &client,
        client
            .request(Method::GET, "erasures?customer=late", "/erasures")
            .expect("request"),
        state,
        Duration::from_mins(10),
    )
    .await
    .expect_err("pending");
    assert_eq!(pending.retry_after, Some(Duration::from_hours(1)));
    let failed = tabula_http::erase::poll_job(
        &client,
        client
            .request(Method::GET, "erasures?customer=x", "/erasures")
            .expect("request"),
        state,
        Duration::from_mins(10),
    )
    .await
    .expect_err("failed");
    assert_eq!(failed.kind, SectionErrorKind::Permanent);
    let _ = fixture;
}
