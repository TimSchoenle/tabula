//! The generated messages round-trip, and rows keep 64-bit numbers exact.

use prost::Message as _;
use tabula_proto::task::v1::{
    AppendRowsRequest, ClaimResponse, ExportPolicy, PROTOCOL, Partition, Phase, Reason, Task,
    export_policy,
};

#[test]
fn a_claimed_task_round_trips() {
    let task = Task {
        task_id: "t-1".to_owned(),
        lease_token: "l-1".to_owned(),
        phase: Phase::Extract.into(),
        section: "orders".to_owned(),
        partition: Some(Partition {
            bounds: r#"{"from":1}"#.to_owned(),
            cost: 3,
        }),
        identifier: Some("a@example.org".to_owned()),
        ..Task::default()
    };
    let response = ClaimResponse { tasks: vec![task] };
    let decoded = ClaimResponse::decode(response.encode_to_vec().as_slice()).expect("decodes");
    assert_eq!(decoded, response);
    assert_eq!(decoded.tasks[0].phase(), Phase::Extract);
}

#[test]
fn rows_keep_ids_above_two_to_the_fifty_third() {
    let row = r#"{"id":9007199254740993}"#.to_owned();
    let request = AppendRowsRequest {
        rows: vec![row.clone()],
        ..AppendRowsRequest::default()
    };
    let decoded = AppendRowsRequest::decode(request.encode_to_vec().as_slice()).expect("decodes");
    assert_eq!(decoded.rows, [row]);
}

#[test]
fn a_policy_with_a_reason_round_trips() {
    let policy = ExportPolicy {
        policy: Some(export_policy::Policy::Excluded(Reason {
            reason: "internal".to_owned(),
        })),
    };
    let decoded = ExportPolicy::decode(policy.encode_to_vec().as_slice()).expect("decodes");
    assert_eq!(decoded, policy);
}

#[test]
fn the_protocol_is_version_one() {
    assert_eq!((PROTOCOL.major, PROTOCOL.minor), (1, 0));
}
