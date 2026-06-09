use super::*;
use crate::gaggle::pb::gaggle_server::Gaggle;
use crate::goose::{GooseMethod, TransactionName};
use crate::metrics::{
    GooseRawRequest, GooseRequestMetric, ScenarioMetric, TransactionDetail, TransactionMetric,
};
use tokio::net::TcpListener;
use tokio_stream::wrappers::TcpListenerStream;
use tokio_stream::StreamExt;
use tonic::transport::Server;

const LOAD_TEST_HASH: u64 = 42;
const TEST_LIFECYCLE_TIMEOUT: std::time::Duration = std::time::Duration::from_millis(10);

fn effective_config() -> EffectiveWorkerConfiguration {
    EffectiveWorkerConfiguration {
        worker_index: 0,
        worker_count: 0,
        users: 10,
        host: "http://localhost".to_string(),
        run_time: "30".to_string(),
        increase_time: "0".to_string(),
        increase_rate: "1".to_string(),
        decrease_time: "0".to_string(),
        decrease_rate: String::new(),
        no_metrics: false,
        no_transaction_metrics: false,
        no_scenario_metrics: false,
        no_reset_metrics: true,
        no_status_codes: false,
        iterations: 0,
    }
}

fn manager(expect_workers: usize, no_hash_check: bool) -> Manager {
    Manager::new(
        expect_workers,
        LOAD_TEST_HASH,
        no_hash_check,
        effective_config(),
        GooseMetrics::default(),
    )
}

fn register_request(worker_id: &str, load_test_hash: u64) -> pb::RegisterWorkerRequest {
    pb::RegisterWorkerRequest {
        worker_id: worker_id.to_string(),
        load_test_hash,
        goose_version: env!("CARGO_PKG_VERSION").to_string(),
        protocol_version: PROTOCOL_VERSION,
    }
}

async fn register_worker(
    manager: &Manager,
    worker_id: &str,
    load_test_hash: u64,
) -> Result<pb::ManagerCommand, Status> {
    let mut stream = manager
        .register_worker(Request::new(register_request(worker_id, load_test_hash)))
        .await?
        .into_inner();

    stream
        .next()
        .await
        .ok_or_else(|| Status::internal("missing manager command"))?
}

async fn register_worker_stream(
    manager: &Manager,
    worker_id: &str,
) -> ReceiverStream<Result<pb::ManagerCommand, Status>> {
    manager
        .register_worker(Request::new(register_request(worker_id, LOAD_TEST_HASH)))
        .await
        .expect("worker should register")
        .into_inner()
}

async fn spawn_manager_server(manager: Manager) -> String {
    spawn_shared_manager_server(manager).await.0
}

async fn spawn_shared_manager_server(manager: Manager) -> (String, Manager) {
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("test manager should bind to localhost");
    let address = listener
        .local_addr()
        .expect("test manager should have a local address");
    let incoming = TcpListenerStream::new(listener);
    let shared_manager = manager.clone();

    tokio::spawn(async move {
        Server::builder()
            .add_service(pb::gaggle_server::GaggleServer::new(manager))
            .serve_with_incoming(incoming)
            .await
            .expect("test manager server should run");
    });

    (format!("http://{address}"), shared_manager)
}

fn request_metric() -> GooseRequestMetric {
    let raw = GooseRawRequest {
        method: GooseMethod::Post,
        url: "http://localhost/path".to_string(),
        headers: vec!["x-test: true".to_string()],
        body: "body".to_string(),
        custom_method: String::new(),
    };
    let mut request = GooseRequestMetric::new(
        raw,
        TransactionDetail {
            scenario_index: 1,
            scenario_name: Arc::from("Scenario"),
            transaction_index: Some(2),
            transaction_name: TransactionName::InheritNameByRequests(Arc::from("Transaction")),
        },
        "request-name",
        123,
        4,
    );
    request.final_url = "http://localhost/final".to_string();
    request.redirected = true;
    request.response_time = 56;
    request.status_code = 201;
    request.success = false;
    request.update = true;
    request.error = "synthetic error".to_string();
    request.coordinated_omission_elapsed = 7;
    request.user_cadence = 8;
    request
}

fn transaction_metric() -> TransactionMetric {
    TransactionMetric {
        elapsed: 234,
        scenario_index: 1,
        transaction_index: 2,
        name: Arc::from("Transaction"),
        run_time: 34,
        success: false,
        user: 4,
    }
}

fn scenario_metric() -> ScenarioMetric {
    ScenarioMetric {
        elapsed: 345,
        name: Arc::from("Scenario"),
        index: 1,
        run_time: 45,
        user: 4,
    }
}

fn assert_request_eq(actual: &GooseRequestMetric, expected: &GooseRequestMetric) {
    assert_eq!(actual.elapsed, expected.elapsed);
    assert_eq!(actual.scenario_index, expected.scenario_index);
    assert_eq!(actual.scenario_name, expected.scenario_name);
    assert_eq!(actual.transaction_index, expected.transaction_index);
    assert_eq!(actual.transaction_name, expected.transaction_name);
    assert_eq!(actual.raw.method, expected.raw.method);
    assert_eq!(actual.raw.url, expected.raw.url);
    assert_eq!(actual.raw.headers, expected.raw.headers);
    assert_eq!(actual.raw.body, expected.raw.body);
    assert_eq!(actual.raw.custom_method, expected.raw.custom_method);
    assert_eq!(actual.name, expected.name);
    assert_eq!(actual.final_url, expected.final_url);
    assert_eq!(actual.redirected, expected.redirected);
    assert_eq!(actual.response_time, expected.response_time);
    assert_eq!(actual.status_code, expected.status_code);
    assert_eq!(actual.success, expected.success);
    assert_eq!(actual.update, expected.update);
    assert_eq!(actual.user, expected.user);
    assert_eq!(actual.error, expected.error);
    assert_eq!(
        actual.coordinated_omission_elapsed,
        expected.coordinated_omission_elapsed
    );
    assert_eq!(actual.user_cadence, expected.user_cadence);
}

fn assert_transaction_eq(actual: &TransactionMetric, expected: &TransactionMetric) {
    assert_eq!(actual.elapsed, expected.elapsed);
    assert_eq!(actual.scenario_index, expected.scenario_index);
    assert_eq!(actual.transaction_index, expected.transaction_index);
    assert_eq!(actual.name, expected.name);
    assert_eq!(actual.run_time, expected.run_time);
    assert_eq!(actual.success, expected.success);
    assert_eq!(actual.user, expected.user);
}

fn assert_scenario_eq(actual: &ScenarioMetric, expected: &ScenarioMetric) {
    assert_eq!(actual.elapsed, expected.elapsed);
    assert_eq!(actual.name, expected.name);
    assert_eq!(actual.index, expected.index);
    assert_eq!(actual.run_time, expected.run_time);
    assert_eq!(actual.user, expected.user);
}

#[tokio::test]
async fn gaggle_manager_registers_worker_with_prepare_config() {
    let manager = manager(2, false);

    let command = register_worker(&manager, "worker-1", LOAD_TEST_HASH)
        .await
        .expect("worker should register");

    assert_eq!(
        command.command,
        pb::manager_command::Command::Prepare as i32
    );
    let config = command.config.expect("prepare should include config");
    assert_eq!(config.worker_index, 0);
    assert_eq!(config.worker_count, 2);
    assert_eq!(config.users, 5);
    assert_eq!(config.host, "http://localhost");
    assert_eq!(config.run_time, "30");
    assert!(config.no_reset_metrics);
    assert_eq!(manager.connected_workers_count().await, 1);
}

#[tokio::test]
async fn gaggle_manager_assigns_stable_worker_indexes() {
    let manager = manager(2, false);

    let first = register_worker(&manager, "worker-1", LOAD_TEST_HASH)
        .await
        .expect("first worker should register")
        .config
        .expect("first worker should receive config");
    let second = register_worker(&manager, "worker-2", LOAD_TEST_HASH)
        .await
        .expect("second worker should register")
        .config
        .expect("second worker should receive config");

    assert_eq!(first.worker_index, 0);
    assert_eq!(second.worker_index, 1);
    assert_eq!(first.worker_count, 2);
    assert_eq!(second.worker_count, 2);
    assert_eq!(first.users, 5);
    assert_eq!(second.users, 5);
}

#[tokio::test]
async fn gaggle_manager_rejects_too_many_workers() {
    let manager = manager(1, false);
    register_worker(&manager, "worker-1", LOAD_TEST_HASH)
        .await
        .expect("first worker should register");

    let error = register_worker(&manager, "worker-2", LOAD_TEST_HASH)
        .await
        .expect_err("second worker should be rejected");

    assert_eq!(error.code(), tonic::Code::ResourceExhausted);
}

#[tokio::test]
async fn gaggle_manager_rejects_hash_mismatch_by_default() {
    let manager = manager(1, false);

    let error = register_worker(&manager, "worker-1", LOAD_TEST_HASH + 1)
        .await
        .expect_err("hash mismatch should be rejected");

    assert_eq!(error.code(), tonic::Code::InvalidArgument);
}

#[tokio::test]
async fn gaggle_manager_allows_hash_mismatch_when_disabled() {
    let manager = manager(1, true);

    register_worker(&manager, "worker-1", LOAD_TEST_HASH + 1)
        .await
        .expect("hash mismatch should be ignored");
}

#[tokio::test]
async fn gaggle_manager_rejects_protocol_mismatch() {
    let manager = manager(1, false);
    let mut request = register_request("worker-1", LOAD_TEST_HASH);
    request.protocol_version = PROTOCOL_VERSION + 1;

    let error = manager
        .register_worker(Request::new(request))
        .await
        .expect_err("protocol mismatch should be rejected");

    assert_eq!(error.code(), tonic::Code::FailedPrecondition);
}

#[tokio::test]
async fn gaggle_worker_registers_with_real_manager_over_grpc() {
    let endpoint = spawn_manager_server(manager(2, false)).await;

    let first =
        register_worker_with_manager(endpoint.clone(), "worker-1".to_string(), LOAD_TEST_HASH)
            .await
            .expect("first worker should register with real manager");
    let second = register_worker_with_manager(endpoint, "worker-2".to_string(), LOAD_TEST_HASH)
        .await
        .expect("second worker should register with real manager");

    assert_eq!(first.config.worker_index, 0);
    assert_eq!(second.config.worker_index, 1);
    assert_eq!(first.config.worker_count, 2);
    assert_eq!(second.config.worker_count, 2);
    assert_eq!(first.config.users, 5);
    assert_eq!(first.config.host, "http://localhost");
    assert!(first.config.no_reset_metrics);
}

#[tokio::test]
async fn gaggle_worker_registration_surfaces_manager_rejections() {
    let endpoint = spawn_manager_server(manager(1, false)).await;

    let error =
        match register_worker_with_manager(endpoint, "worker-1".to_string(), LOAD_TEST_HASH + 1)
            .await
        {
            Ok(_) => panic!("hash mismatch should be rejected by real manager"),
            Err(error) => error,
        };

    match error {
        WorkerRegistrationError::Rpc(status) => {
            assert_eq!(status.code(), tonic::Code::InvalidArgument);
        }
        unexpected => panic!("unexpected error: {unexpected:?}"),
    }
}

#[tokio::test]
async fn gaggle_worker_registration_surfaces_too_many_workers() {
    let endpoint = spawn_manager_server(manager(1, false)).await;

    register_worker_with_manager(endpoint.clone(), "worker-1".to_string(), LOAD_TEST_HASH)
        .await
        .expect("first worker should register with real manager");
    let error = match register_worker_with_manager(endpoint, "worker-2".to_string(), LOAD_TEST_HASH)
        .await
    {
        Ok(_) => panic!("second worker should be rejected by real manager"),
        Err(error) => error,
    };

    match error {
        WorkerRegistrationError::Rpc(status) => {
            assert_eq!(status.code(), tonic::Code::ResourceExhausted);
        }
        unexpected => panic!("unexpected error: {unexpected:?}"),
    }
}

#[tokio::test]
async fn gaggle_worker_streams_metrics_to_real_manager() {
    let (endpoint, manager) = spawn_shared_manager_server(manager(1, false)).await;
    let metrics = vec![GooseMetric::Request(Box::new(request_metric()))];

    let accepted_metrics = stream_worker_metrics_to_manager(endpoint, metrics)
        .await
        .expect("worker metrics should stream to real manager");

    assert_eq!(accepted_metrics, 1);
    assert_eq!(manager.accepted_metrics_count(), 1);
    assert_eq!(manager.retained_worker_metrics_count(), 0);
    assert_eq!(
        manager.take_metrics().await.requests["POST request-name"].fail_count,
        1
    );
}

#[tokio::test]
async fn gaggle_manager_lifecycle_times_out_waiting_for_missing_workers() {
    let manager = manager(1, false);

    let error = run_manager_lifecycle(manager, TEST_LIFECYCLE_TIMEOUT)
        .await
        .expect_err("manager should time out when no workers register");

    match error {
        ManagerError::LifecycleTimeout {
            stage,
            expected_workers,
            observed_workers,
            ..
        } => {
            assert_eq!(stage, "worker registration");
            assert_eq!(expected_workers, 1);
            assert_eq!(observed_workers, 0);
        }
        unexpected => panic!("unexpected error: {unexpected:?}"),
    }
}

#[tokio::test]
async fn gaggle_manager_lifecycle_times_out_waiting_for_worker_completion() {
    let manager = manager(1, false);
    let mut stream = register_worker_stream(&manager, "worker-1").await;
    stream
        .next()
        .await
        .expect("manager should send prepare")
        .expect("prepare should be valid");

    let error = run_manager_lifecycle(manager, TEST_LIFECYCLE_TIMEOUT)
        .await
        .expect_err("manager should time out when worker never completes");

    match error {
        ManagerError::LifecycleTimeout {
            stage,
            expected_workers,
            observed_workers,
            ..
        } => {
            assert_eq!(stage, "worker completion");
            assert_eq!(expected_workers, 1);
            assert_eq!(observed_workers, 0);
        }
        unexpected => panic!("unexpected error: {unexpected:?}"),
    }
}

#[tokio::test]
async fn gaggle_manager_lifecycle_times_out_waiting_for_metric_streams() {
    let manager = manager(1, false);
    let mut stream = register_worker_stream(&manager, "worker-1").await;
    stream
        .next()
        .await
        .expect("manager should send prepare")
        .expect("prepare should be valid");
    manager
        .send_status(Request::new(pb::WorkerStatus {
            worker_id: "worker-1".to_string(),
            phase: "completed".to_string(),
            active_users: 0,
            total_users: 1,
            completed_users: 1,
            last_error: String::new(),
        }))
        .await
        .expect("worker status should be accepted");

    let error = run_manager_lifecycle(manager, TEST_LIFECYCLE_TIMEOUT)
        .await
        .expect_err("manager should time out when worker never streams metrics");

    match error {
        ManagerError::LifecycleTimeout {
            stage,
            expected_workers,
            observed_workers,
            ..
        } => {
            assert_eq!(stage, "worker metric streams");
            assert_eq!(expected_workers, 1);
            assert_eq!(observed_workers, 0);
        }
        unexpected => panic!("unexpected error: {unexpected:?}"),
    }
}

#[tokio::test]
async fn gaggle_manager_lifecycle_treats_worker_status_as_progress() {
    let manager = manager(1, false);
    let mut stream = register_worker_stream(&manager, "worker-1").await;
    stream
        .next()
        .await
        .expect("manager should send prepare")
        .expect("prepare should be valid");

    let lifecycle_manager = manager.clone();
    let lifecycle = tokio::spawn(async move {
        run_manager_lifecycle(lifecycle_manager, TEST_LIFECYCLE_TIMEOUT).await
    });

    for _ in 0..5 {
        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        manager
            .send_status(Request::new(pb::WorkerStatus {
                worker_id: "worker-1".to_string(),
                phase: "running".to_string(),
                active_users: 1,
                total_users: 1,
                completed_users: 0,
                last_error: String::new(),
            }))
            .await
            .expect("worker heartbeat should be accepted");
    }

    manager
        .send_status(Request::new(pb::WorkerStatus {
            worker_id: "worker-1".to_string(),
            phase: "completed".to_string(),
            active_users: 0,
            total_users: 1,
            completed_users: 1,
            last_error: String::new(),
        }))
        .await
        .expect("worker completion should be accepted");
    manager
        .state
        .events_tx
        .send(ManagerEvent::MetricStreamEnded("worker-1".to_string()))
        .await
        .expect("metric stream end should be queued");

    lifecycle
        .await
        .expect("lifecycle task should finish")
        .expect("worker heartbeats should prevent inactivity timeout");
}

#[tokio::test]
async fn gaggle_manager_lifecycle_fails_when_worker_reports_failure() {
    let manager = manager(1, false);
    let mut stream = register_worker_stream(&manager, "worker-1").await;
    stream
        .next()
        .await
        .expect("manager should send prepare")
        .expect("prepare should be valid");
    let lifecycle_manager = manager.clone();
    let lifecycle = tokio::spawn(async move {
        run_manager_lifecycle(lifecycle_manager, TEST_LIFECYCLE_TIMEOUT).await
    });

    manager
        .send_status(Request::new(pb::WorkerStatus {
            worker_id: "worker-1".to_string(),
            phase: "failed".to_string(),
            active_users: 0,
            total_users: 1,
            completed_users: 0,
            last_error: "transaction error".to_string(),
        }))
        .await
        .expect("worker status should be accepted");

    let error = lifecycle
        .await
        .expect("lifecycle task should finish")
        .expect_err("manager should fail when worker reports failure");

    match error {
        ManagerError::WorkerFailed(error) => {
            assert!(error.contains("worker-1"));
            assert!(error.contains("transaction error"));
        }
        unexpected => panic!("unexpected error: {unexpected:?}"),
    }
}

#[test]
fn gaggle_request_metric_round_trips() {
    let expected = request_metric();
    let proto = pb::WorkerMetric::from(GooseMetric::Request(Box::new(expected.clone())));
    let actual = GooseMetric::try_from(proto).expect("request metric should convert");

    match actual {
        GooseMetric::Request(actual) => assert_request_eq(&actual, &expected),
        unexpected => panic!("unexpected metric: {:?}", unexpected),
    }
}

#[test]
fn gaggle_transaction_metric_round_trips() {
    let expected = transaction_metric();
    let proto = pb::WorkerMetric::from(GooseMetric::Transaction(expected.clone()));
    let actual = GooseMetric::try_from(proto).expect("transaction metric should convert");

    match actual {
        GooseMetric::Transaction(actual) => assert_transaction_eq(&actual, &expected),
        unexpected => panic!("unexpected metric: {:?}", unexpected),
    }
}

#[test]
fn gaggle_scenario_metric_round_trips() {
    let expected = scenario_metric();
    let proto = pb::WorkerMetric::from(GooseMetric::Scenario(expected.clone()));
    let actual = GooseMetric::try_from(proto).expect("scenario metric should convert");

    match actual {
        GooseMetric::Scenario(actual) => assert_scenario_eq(&actual, &expected),
        unexpected => panic!("unexpected metric: {:?}", unexpected),
    }
}

#[test]
fn gaggle_all_metric_round_trips_without_dropping_payloads() {
    let expected_request = request_metric();
    let expected_transaction = transaction_metric();
    let expected_scenario = scenario_metric();
    let proto = pb::WorkerMetric::from(GooseMetric::All {
        request: Box::new(expected_request.clone()),
        transaction: expected_transaction.clone(),
        scenario: expected_scenario.clone(),
    });

    let actual = GooseMetric::try_from(proto).expect("combined metric should convert");

    match actual {
        GooseMetric::All {
            request,
            transaction,
            scenario,
        } => {
            assert_request_eq(&request, &expected_request);
            assert_transaction_eq(&transaction, &expected_transaction);
            assert_scenario_eq(&scenario, &expected_scenario);
        }
        unexpected => panic!("unexpected metric: {:?}", unexpected),
    }
}
