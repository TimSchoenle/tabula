//! The tabula task API, `tabula.task.v1`: the protobuf messages and the tonic client and server
//! of [`task::v1::task_service_client::TaskServiceClient`] and
//! [`task::v1::task_service_server::TaskService`].
//!
//! The code under `src/gen` is generated from `proto/tabula/task/v1/task.proto` by
//! `cargo xtask proto` and committed, so building this crate needs no `protoc`. CI regenerates it
//! and fails on any difference.
//!
//! The client is built without a transport: wrap any [`tonic::client::GrpcService`], such as a
//! `tonic::transport::Channel`, in it.
//!
//! `Task`, `AppendRowsRequest` and `Restriction` carry a subject's identifiers, exported rows or
//! a lease token. Their `Debug` leaves those fields out.

mod redact;

/// The `tabula` protobuf package.
pub mod task {
    /// Version 1 of the task API.
    pub mod v1 {
        #![expect(
            missing_docs,
            clippy::pedantic,
            clippy::allow_attributes,
            clippy::allow_attributes_without_reason,
            reason = "generated code; the proto file carries the documentation"
        )]
        include!("gen/tabula.task.v1.rs");

        /// The protocol version this crate speaks.
        pub const PROTOCOL: ProtocolVersion = ProtocolVersion { major: 1, minor: 0 };
    }
}

pub mod trace;
