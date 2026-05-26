//! Gaggle distributed load-test protocol support.
//!
//! This module intentionally starts with only protobuf bindings and lossless metric
//! conversion. Manager/Worker runtime wiring is built on top of these conversions.

use std::collections::HashMap;
use std::convert::TryFrom;
use std::sync::Arc;

use crate::goose::{GooseMethod, TransactionName};
use crate::metrics::{
    GooseMetric, GooseRawRequest, GooseRequestMetric, ScenarioMetric, TransactionMetric,
};
use tokio::sync::{mpsc, RwLock};
use tokio_stream::wrappers::ReceiverStream;
use tonic::{Request, Response, Status};

pub mod pb {
    tonic::include_proto!("gaggle");
}

/// Gaggle protocol version supported by this implementation.
pub const PROTOCOL_VERSION: u32 = 1;

/// Effective configuration sent by a Manager to each Worker when it registers.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EffectiveWorkerConfiguration {
    pub worker_index: u32,
    pub worker_count: u32,
    pub users: u64,
    pub host: String,
    pub run_time: String,
    pub increase_time: String,
    pub increase_rate: String,
    pub decrease_time: String,
    pub decrease_rate: String,
    pub no_metrics: bool,
    pub no_transaction_metrics: bool,
    pub no_scenario_metrics: bool,
    pub no_reset_metrics: bool,
    pub no_status_codes: bool,
}

impl From<EffectiveWorkerConfiguration> for pb::EffectiveWorkerConfig {
    fn from(config: EffectiveWorkerConfiguration) -> Self {
        pb::EffectiveWorkerConfig {
            worker_index: config.worker_index,
            worker_count: config.worker_count,
            users: config.users,
            host: config.host,
            run_time: config.run_time,
            increase_time: config.increase_time,
            increase_rate: config.increase_rate,
            decrease_time: config.decrease_time,
            decrease_rate: config.decrease_rate,
            no_metrics: config.no_metrics,
            no_transaction_metrics: config.no_transaction_metrics,
            no_scenario_metrics: config.no_scenario_metrics,
            no_reset_metrics: config.no_reset_metrics,
            no_status_codes: config.no_status_codes,
        }
    }
}

/// Minimal Gaggle Manager control-plane service.
#[derive(Debug)]
pub struct Manager {
    expect_workers: usize,
    load_test_hash: u64,
    no_hash_check: bool,
    effective_config: EffectiveWorkerConfiguration,
    workers: RwLock<HashMap<String, u32>>,
}

impl Manager {
    pub fn new(
        expect_workers: usize,
        load_test_hash: u64,
        no_hash_check: bool,
        mut effective_config: EffectiveWorkerConfiguration,
    ) -> Self {
        effective_config.worker_count = expect_workers as u32;

        Manager {
            expect_workers,
            load_test_hash,
            no_hash_check,
            effective_config,
            workers: RwLock::new(HashMap::new()),
        }
    }

    pub async fn connected_workers_count(&self) -> usize {
        self.workers.read().await.len()
    }
}

#[tonic::async_trait]
impl pb::gaggle_server::Gaggle for Manager {
    type RegisterWorkerStream = ReceiverStream<Result<pb::ManagerCommand, Status>>;

    async fn register_worker(
        &self,
        request: Request<pb::RegisterWorkerRequest>,
    ) -> Result<Response<Self::RegisterWorkerStream>, Status> {
        let request = request.into_inner();

        if request.protocol_version != PROTOCOL_VERSION {
            return Err(Status::failed_precondition(format!(
                "unsupported Gaggle protocol version: expected {}, got {}",
                PROTOCOL_VERSION, request.protocol_version
            )));
        }

        if !self.no_hash_check && request.load_test_hash != self.load_test_hash {
            return Err(Status::invalid_argument(format!(
                "worker load-test hash mismatch: expected {}, got {}",
                self.load_test_hash, request.load_test_hash
            )));
        }

        let mut workers = self.workers.write().await;
        if workers.contains_key(&request.worker_id) {
            return Err(Status::already_exists(format!(
                "worker already registered: {}",
                request.worker_id
            )));
        }
        if workers.len() >= self.expect_workers {
            return Err(Status::resource_exhausted(
                "all expected workers are already registered",
            ));
        }

        let worker_index = workers.len() as u32;
        workers.insert(request.worker_id, worker_index);
        drop(workers);

        let mut config = self.effective_config.clone();
        config.worker_index = worker_index;
        let prepare = pb::ManagerCommand {
            command: pb::manager_command::Command::Prepare as i32,
            config: Some(config.into()),
        };

        let (tx, rx) = mpsc::channel(1);
        tx.send(Ok(prepare))
            .await
            .map_err(|_| Status::internal("failed to queue prepare command"))?;

        Ok(Response::new(ReceiverStream::new(rx)))
    }

    async fn stream_metrics(
        &self,
        _request: Request<tonic::Streaming<pb::WorkerMetric>>,
    ) -> Result<Response<pb::StreamMetricsResponse>, Status> {
        Ok(Response::new(pb::StreamMetricsResponse {}))
    }

    async fn send_status(
        &self,
        _request: Request<pb::WorkerStatus>,
    ) -> Result<Response<pb::Empty>, Status> {
        Ok(Response::new(pb::Empty {}))
    }
}

impl From<GooseMetric> for pb::WorkerMetric {
    fn from(metric: GooseMetric) -> Self {
        match metric {
            GooseMetric::Request(request) => pb::WorkerMetric {
                metric: Some(pb::worker_metric::Metric::Request((&*request).into())),
            },
            GooseMetric::Transaction(transaction) => pb::WorkerMetric {
                metric: Some(pb::worker_metric::Metric::Transaction(
                    (&transaction).into(),
                )),
            },
            GooseMetric::Scenario(scenario) => pb::WorkerMetric {
                metric: Some(pb::worker_metric::Metric::Scenario((&scenario).into())),
            },
            GooseMetric::All {
                request,
                transaction,
                scenario,
            } => pb::WorkerMetric {
                metric: Some(pb::worker_metric::Metric::All(pb::CombinedMetric {
                    request: Some((&*request).into()),
                    transaction: Some((&transaction).into()),
                    scenario: Some((&scenario).into()),
                })),
            },
        }
    }
}

impl TryFrom<pb::WorkerMetric> for GooseMetric {
    type Error = &'static str;

    fn try_from(metric: pb::WorkerMetric) -> Result<Self, Self::Error> {
        match metric.metric.ok_or("missing worker metric payload")? {
            pb::worker_metric::Metric::Request(request) => Ok(GooseMetric::Request(Box::new(
                GooseRequestMetric::try_from(request)?,
            ))),
            pb::worker_metric::Metric::Transaction(transaction) => Ok(GooseMetric::Transaction(
                TransactionMetric::try_from(transaction)?,
            )),
            pb::worker_metric::Metric::Scenario(scenario) => {
                Ok(GooseMetric::Scenario(ScenarioMetric::from(scenario)))
            }
            pb::worker_metric::Metric::All(all) => Ok(GooseMetric::All {
                request: Box::new(GooseRequestMetric::try_from(
                    all.request.ok_or("missing combined request metric")?,
                )?),
                transaction: TransactionMetric::try_from(
                    all.transaction
                        .ok_or("missing combined transaction metric")?,
                )?,
                scenario: ScenarioMetric::from(
                    all.scenario.ok_or("missing combined scenario metric")?,
                ),
            }),
        }
    }
}

impl From<&GooseRequestMetric> for pb::RequestMetric {
    fn from(request: &GooseRequestMetric) -> Self {
        pb::RequestMetric {
            elapsed: request.elapsed,
            scenario_index: request.scenario_index as u64,
            scenario_name: request.scenario_name.to_string(),
            transaction_index: request.transaction_index as u64,
            transaction_name: Some((&request.transaction_name).into()),
            raw: Some((&request.raw).into()),
            name: request.name.to_string(),
            final_url: request.final_url.clone(),
            redirected: request.redirected,
            response_time: request.response_time,
            status_code: request.status_code as u32,
            success: request.success,
            update: request.update,
            user: request.user as u64,
            error: request.error.clone(),
            coordinated_omission_elapsed: request.coordinated_omission_elapsed,
            user_cadence: request.user_cadence,
        }
    }
}

impl TryFrom<pb::RequestMetric> for GooseRequestMetric {
    type Error = &'static str;

    fn try_from(request: pb::RequestMetric) -> Result<Self, Self::Error> {
        Ok(GooseRequestMetric {
            elapsed: request.elapsed,
            scenario_index: request.scenario_index as usize,
            scenario_name: Arc::from(request.scenario_name),
            transaction_index: request.transaction_index as usize,
            transaction_name: request
                .transaction_name
                .ok_or("missing transaction name")?
                .try_into()?,
            raw: request.raw.ok_or("missing raw request")?.try_into()?,
            name: Arc::from(request.name),
            final_url: request.final_url,
            redirected: request.redirected,
            response_time: request.response_time,
            status_code: request.status_code as u16,
            success: request.success,
            update: request.update,
            user: request.user as usize,
            error: request.error,
            coordinated_omission_elapsed: request.coordinated_omission_elapsed,
            user_cadence: request.user_cadence,
        })
    }
}

impl From<&TransactionMetric> for pb::TransactionMetric {
    fn from(transaction: &TransactionMetric) -> Self {
        pb::TransactionMetric {
            elapsed: transaction.elapsed,
            scenario_index: transaction.scenario_index as u64,
            transaction_index: transaction.transaction_index as u64,
            name: transaction.name.to_string(),
            run_time: transaction.run_time,
            success: transaction.success,
            user: transaction.user as u64,
        }
    }
}

impl TryFrom<pb::TransactionMetric> for TransactionMetric {
    type Error = &'static str;

    fn try_from(transaction: pb::TransactionMetric) -> Result<Self, Self::Error> {
        Ok(TransactionMetric {
            elapsed: transaction.elapsed,
            scenario_index: transaction.scenario_index as usize,
            transaction_index: transaction.transaction_index as usize,
            name: Arc::from(transaction.name),
            run_time: transaction.run_time,
            success: transaction.success,
            user: transaction.user as usize,
        })
    }
}

impl From<&ScenarioMetric> for pb::ScenarioMetric {
    fn from(scenario: &ScenarioMetric) -> Self {
        pb::ScenarioMetric {
            elapsed: scenario.elapsed,
            name: scenario.name.to_string(),
            index: scenario.index as u64,
            run_time: scenario.run_time,
            user: scenario.user as u64,
        }
    }
}

impl From<pb::ScenarioMetric> for ScenarioMetric {
    fn from(scenario: pb::ScenarioMetric) -> Self {
        ScenarioMetric {
            elapsed: scenario.elapsed,
            name: Arc::from(scenario.name),
            index: scenario.index as usize,
            run_time: scenario.run_time,
            user: scenario.user as usize,
        }
    }
}

impl From<&GooseRawRequest> for pb::RawRequest {
    fn from(raw: &GooseRawRequest) -> Self {
        pb::RawRequest {
            method: pb::GooseMethod::from(raw.method) as i32,
            url: raw.url.clone(),
            headers: raw.headers.clone(),
            body: raw.body.clone(),
            custom_method: raw.custom_method.clone(),
        }
    }
}

impl TryFrom<pb::RawRequest> for GooseRawRequest {
    type Error = &'static str;

    fn try_from(raw: pb::RawRequest) -> Result<Self, Self::Error> {
        Ok(GooseRawRequest {
            method: GooseMethod::try_from(
                pb::GooseMethod::try_from(raw.method).map_err(|_| "invalid goose method")?,
            )?,
            url: raw.url,
            headers: raw.headers,
            body: raw.body,
            custom_method: raw.custom_method,
        })
    }
}

impl From<GooseMethod> for pb::GooseMethod {
    fn from(method: GooseMethod) -> Self {
        match method {
            GooseMethod::Delete => pb::GooseMethod::Delete,
            GooseMethod::Get => pb::GooseMethod::Get,
            GooseMethod::Head => pb::GooseMethod::Head,
            GooseMethod::Patch => pb::GooseMethod::Patch,
            GooseMethod::Post => pb::GooseMethod::Post,
            GooseMethod::Put => pb::GooseMethod::Put,
            GooseMethod::Custom => pb::GooseMethod::Custom,
        }
    }
}

impl TryFrom<pb::GooseMethod> for GooseMethod {
    type Error = &'static str;

    fn try_from(method: pb::GooseMethod) -> Result<Self, Self::Error> {
        Ok(match method {
            pb::GooseMethod::Delete => GooseMethod::Delete,
            pb::GooseMethod::Get => GooseMethod::Get,
            pb::GooseMethod::Head => GooseMethod::Head,
            pb::GooseMethod::Patch => GooseMethod::Patch,
            pb::GooseMethod::Post => GooseMethod::Post,
            pb::GooseMethod::Put => GooseMethod::Put,
            pb::GooseMethod::Custom => GooseMethod::Custom,
        })
    }
}

impl From<&TransactionName> for pb::TransactionName {
    fn from(name: &TransactionName) -> Self {
        match name {
            TransactionName::InheritNameByRequests(name) => pb::TransactionName {
                name: Some(pb::transaction_name::Name::InheritNameByRequests(
                    name.to_string(),
                )),
            },
            TransactionName::TransactionOnly(name) => pb::TransactionName {
                name: Some(pb::transaction_name::Name::TransactionOnly(
                    name.to_string(),
                )),
            },
        }
    }
}

impl TryFrom<pb::TransactionName> for TransactionName {
    type Error = &'static str;

    fn try_from(name: pb::TransactionName) -> Result<Self, Self::Error> {
        match name.name.ok_or("missing transaction name payload")? {
            pb::transaction_name::Name::InheritNameByRequests(name) => {
                Ok(TransactionName::InheritNameByRequests(Arc::from(name)))
            }
            pb::transaction_name::Name::TransactionOnly(name) => {
                Ok(TransactionName::TransactionOnly(Arc::from(name)))
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::gaggle::pb::gaggle_server::Gaggle;
    use crate::metrics::TransactionDetail;
    use tokio_stream::StreamExt;

    const LOAD_TEST_HASH: u64 = 42;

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
        }
    }

    fn manager(expect_workers: usize, no_hash_check: bool) -> Manager {
        Manager::new(
            expect_workers,
            LOAD_TEST_HASH,
            no_hash_check,
            effective_config(),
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
        assert_eq!(config.users, 10);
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
}
