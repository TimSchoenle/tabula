# tabula-proto

The task API of [tabula](../../README.md), `tabula.task.v1`: the protocol remote workers speak
with `tabula-server` to register their sections, claim tasks, stream rows and settle. The
contract is [`proto/tabula/task/v1/task.proto`](../../proto/tabula/task/v1/task.proto); this crate
holds the prost messages and the tonic client and server generated from it.

The generated code is committed, so a consumer builds it without `protoc` or any code generator.
After changing the proto, run

```sh
cargo xtask proto
```

which compiles it with [protox](https://docs.rs/protox) (a protobuf compiler in Rust) and writes
`src/gen`. CI runs the same command and fails on any difference, and runs `buf lint` and
`buf breaking` against the base branch.

The client is generated without a transport: wrap a `tonic::transport::Channel`, or any
`tonic::client::GrpcService`, in `TaskServiceClient::new`. `PROTOCOL` is the version this crate
speaks; the server accepts its own major version at its own minor version or the one before.

Rows travel as `repeated string`, one JSON object per string, not as `google.protobuf.Struct`,
whose numbers are doubles and would lose 64-bit ids above 2^53.
