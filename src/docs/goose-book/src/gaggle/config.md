# Run-time Flags

* `--manager`: starts a Goose process in Manager mode. There currently can only be one Manager per Gaggle.
* `--worker`: starts a Goose process in Worker mode. How many Workers are in a given Gaggle is defined by the `--expect-workers` option, documented below.
* `--no-hash-check`: tells Goose to ignore if the load test application doesn't match between Worker(s) and the Manager. This is not recommended, and can cause the application to fail or panic.

The `--no-metrics`, `--no-reset-metrics`, `--no-status-codes`, and `--no-hash-check` flags must be set on the Manager. Workers inherit these flags from the Manager.

# Run-time Options

* `--expect-workers <expect-workers>`: configures how many Workers the Manager waits for before starting the load test. This option is required in Manager mode.
* `--manager-bind-host <manager-bind-host>`: configures the host that the Manager listens on. By default Goose will listen on all interfaces, or `0.0.0.0`.
* `--manager-bind-port <manager-bind-port>`: configures the port that the Manager listens on. By default Goose will listen on port `5115`.
* `--manager-host <manager-host>`: configures the host that the Worker will talk to the Manager on. By default, a Goose Worker will connect to the localhost, or `127.0.0.1`. In a distributed load test, this must be set to the IP of the Goose Manager.
* `--manager-port <manager-port>`: configures the port that a Worker will talk to the Manager on. By default, a Goose Worker will connect to port `5115`.
* `--gaggle-timeout <gaggle-timeout>`: configures the Manager lifecycle timeout, in seconds. The default is `60`. The timeout applies separately while waiting for Workers to register, complete the run, and finish streaming metrics.

The `--users`, `--increase-time`, `--increase-rate`, `--decrease-time`, `--decrease-rate`, `--host`, `--run-time`, and `--iterations` options must be set on the Manager. Workers inherit these options from the Manager.

The Manager distributes the configured users across Workers. For example, `--users 10 --expect-workers 3` assigns 4 users to the first Worker and 3 users to each remaining Worker.

The `--throttle-requests` option must be configured on each Worker, and can be set to a different value on each Worker if desired.
