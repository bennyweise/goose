# Gaggle Technical Details

Goose uses [`tonic`](https://docs.rs/tonic/) gRPC services and [`prost`](https://docs.rs/prost/) generated protobuf messages to communicate between the Manager and Workers.

Workers initiate all network connections. Each Worker registers with the Manager, receives an effective configuration, waits for a run command, executes the normal Goose load-test lifecycle locally, streams raw metrics back to the Manager, reports completion, and exits when the Manager sends shutdown.

The Manager validates each Worker before accepting it:

* the Gaggle protocol version must match;
* the Worker load-test hash must match the Manager's hash unless `--no-hash-check` is set;
* Worker IDs must be unique; and
* no more than `--expect-workers` Workers may register.

After all expected Workers register, the Manager sends the run command, waits for each Worker to complete, waits for metric streams to finish, aggregates Worker metrics, and sends shutdown. Each lifecycle wait is bounded by `--gaggle-timeout`.

## Compile-time Feature

Gaggle support is a compile-time Cargo feature that must be enabled.

The `gaggle` feature can be enabled from the command line by adding `--features gaggle` to your cargo command.

When writing load test applications, you can default to compiling in the Gaggle feature in the `dependencies` section of your `Cargo.toml`, for example:

```toml
[dependencies]
goose = { version = "^0.19", features = ["gaggle"] }
```
