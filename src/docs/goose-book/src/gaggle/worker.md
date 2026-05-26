# Gaggle Worker

A Goose process can be either a Manager or a Worker, not both. Therefore, it is often useful to launch the first Worker on the same server that the Manager is running on. If not otherwise configured, a Goose Worker tries to connect to the Manager on localhost (`127.0.0.1:5115`).

Workers receive their effective load-test configuration from the Manager. Configure the target host, user count, run timing, metric flags, and iterations on the Manager; each Worker applies the Manager-provided configuration when it receives the run command.

## Examples

Starting a Worker that connects to a Manager running on the same server:

```bash
cargo run --features gaggle --example simple -- --worker -v
```

In our [earlier example](manager.md), we expected 2 Workers. The second Goose process should be started on a different server. This will require telling it the host where the Goose Manager process is running. For example:

```bash
cargo run --features gaggle --example simple -- --worker --manager-host 192.168.1.55 -v
```

Once all expected Workers are running, the distributed load test automatically starts. We set the `-v` flag so Goose provides verbose output indicating what is happening. In our example, the load test runs until it is canceled. You can cancel the Manager or either Worker process; the Manager also exits with an error if a Worker reports failure or if Workers do not complete before the configured `--gaggle-timeout`.
