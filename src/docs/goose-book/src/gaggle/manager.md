# Gaggle Manager

To launch a Gaggle, you first must start a Goose application in Manager mode. Most load-test configuration happens in the Manager. To start, add the `--manager` flag and `--expect-workers` option, the latter necessary to tell the Manager process how many Worker processes it will coordinate.

The Manager listens on `0.0.0.0:5115` by default. Use `--manager-bind-host` and `--manager-bind-port` to change the address Workers connect to. The Manager waits for all expected Workers to register, sends them a run command, collects metrics, and then sends a shutdown command.

## Example

_Configure a Goose Manager to listen on all interfaces on the default port (0.0.0.0:5115), waiting for 2 Goose Worker processes._

```bash
cargo run --features gaggle --example simple -- --manager --expect-workers 2 --host http://local.dev/
```

_Configure a Manager to fail if Workers do not register, complete, or stream metrics within 30 seconds per lifecycle stage._

```bash
cargo run --features gaggle --example simple -- --manager --expect-workers 2 --gaggle-timeout 30 --host http://local.dev/
```

The Manager validates that Workers are running the same load test by comparing a load-test hash. You can disable this with `--no-hash-check`, but doing so is not recommended because mismatched Manager and Worker applications can fail at runtime.
