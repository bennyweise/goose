//! Gaggle distributed load-test protocol support.
//!
//! This module intentionally starts with only protobuf bindings and lossless metric
//! conversion. Manager/Worker runtime wiring is built on top of these conversions.

use std::collections::{HashMap, HashSet};
use std::convert::TryFrom;
use std::fmt;
use std::net::SocketAddr;
use std::sync::{
    atomic::{AtomicUsize, Ordering},
    Arc,
};

use crate::goose::{GooseMethod, TransactionName};
use crate::metrics::{
    GooseMetric, GooseRawRequest, GooseRequestMetric, ScenarioMetric, TransactionMetric,
};
use tokio::net::TcpListener;
use tokio::sync::{mpsc, Notify, RwLock};
use tokio_stream::{wrappers::ReceiverStream, wrappers::TcpListenerStream, StreamExt};
use tonic::transport::Server;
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
    pub iterations: u64,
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
            iterations: config.iterations,
        }
    }
}

impl TryFrom<pb::EffectiveWorkerConfig> for EffectiveWorkerConfiguration {
    type Error = &'static str;

    fn try_from(config: pb::EffectiveWorkerConfig) -> Result<Self, Self::Error> {
        if config.worker_count == 0 {
            return Err("worker count must be greater than zero");
        }
        if config.worker_index >= config.worker_count {
            return Err("worker index must be less than worker count");
        }

        Ok(EffectiveWorkerConfiguration {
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
            iterations: config.iterations,
        })
    }
}

/// Successful Worker registration response from the Manager.
pub struct WorkerRegistration {
    pub config: EffectiveWorkerConfiguration,
    pub commands: tonic::Streaming<pb::ManagerCommand>,
}

/// Errors that can prevent a Worker from registering with a Manager.
#[derive(Debug)]
pub enum WorkerRegistrationError {
    Transport(tonic::transport::Error),
    Rpc(Status),
    MissingInitialCommand,
    UnexpectedInitialCommand(i32),
    MissingEffectiveConfig,
    InvalidEffectiveConfig(&'static str),
}

impl fmt::Display for WorkerRegistrationError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            WorkerRegistrationError::Transport(error) => {
                write!(formatter, "failed to connect to Gaggle manager: {error}")
            }
            WorkerRegistrationError::Rpc(status) => {
                write!(
                    formatter,
                    "Gaggle manager rejected worker registration: {status}"
                )
            }
            WorkerRegistrationError::MissingInitialCommand => {
                write!(
                    formatter,
                    "Gaggle manager closed registration stream before prepare"
                )
            }
            WorkerRegistrationError::UnexpectedInitialCommand(command) => write!(
                formatter,
                "Gaggle manager sent unexpected initial command: {command}"
            ),
            WorkerRegistrationError::MissingEffectiveConfig => write!(
                formatter,
                "Gaggle manager prepare command did not include effective configuration"
            ),
            WorkerRegistrationError::InvalidEffectiveConfig(error) => write!(
                formatter,
                "Gaggle manager sent invalid effective configuration: {error}"
            ),
        }
    }
}

impl std::error::Error for WorkerRegistrationError {}

impl From<tonic::transport::Error> for WorkerRegistrationError {
    fn from(error: tonic::transport::Error) -> Self {
        WorkerRegistrationError::Transport(error)
    }
}

impl From<Status> for WorkerRegistrationError {
    fn from(status: Status) -> Self {
        WorkerRegistrationError::Rpc(status)
    }
}

/// Register a Worker with a Manager and return the Manager-provided effective configuration.
pub async fn register_worker_with_manager(
    manager_endpoint: String,
    worker_id: String,
    load_test_hash: u64,
) -> Result<WorkerRegistration, WorkerRegistrationError> {
    let mut client = pb::gaggle_client::GaggleClient::connect(manager_endpoint).await?;
    let request = pb::RegisterWorkerRequest {
        worker_id,
        load_test_hash,
        goose_version: env!("CARGO_PKG_VERSION").to_string(),
        protocol_version: PROTOCOL_VERSION,
    };
    let mut commands = client.register_worker(request).await?.into_inner();

    let prepare = commands
        .next()
        .await
        .ok_or(WorkerRegistrationError::MissingInitialCommand)??;
    if prepare.command != pb::manager_command::Command::Prepare as i32 {
        return Err(WorkerRegistrationError::UnexpectedInitialCommand(
            prepare.command,
        ));
    }
    let config = prepare
        .config
        .ok_or(WorkerRegistrationError::MissingEffectiveConfig)?
        .try_into()
        .map_err(WorkerRegistrationError::InvalidEffectiveConfig)?;

    Ok(WorkerRegistration { config, commands })
}

/// Stream Worker metrics to a Manager.
pub async fn stream_worker_metrics_to_manager(
    manager_endpoint: String,
    metrics: Vec<GooseMetric>,
) -> Result<u64, WorkerRegistrationError> {
    let mut client = pb::gaggle_client::GaggleClient::connect(manager_endpoint).await?;
    let stream = tokio_stream::iter(metrics.into_iter().map(pb::WorkerMetric::from));
    let response = client.stream_metrics(stream).await?.into_inner();

    Ok(response.accepted_metrics)
}

/// Send Worker status to a Manager.
pub async fn send_worker_status_to_manager(
    manager_endpoint: String,
    worker_id: String,
    phase: String,
    active_users: u64,
    total_users: u64,
    completed_users: u64,
    last_error: String,
) -> Result<(), WorkerRegistrationError> {
    let mut client = pb::gaggle_client::GaggleClient::connect(manager_endpoint).await?;
    client
        .send_status(pb::WorkerStatus {
            worker_id,
            active_users,
            total_users,
            completed_users,
            phase,
            last_error,
        })
        .await?;

    Ok(())
}

/// Errors that can prevent a Manager from serving the Gaggle control plane.
#[derive(Debug)]
pub enum ManagerError {
    InvalidBindAddress(std::net::AddrParseError),
    Io(std::io::Error),
    Transport(tonic::transport::Error),
}

impl fmt::Display for ManagerError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            ManagerError::InvalidBindAddress(error) => {
                write!(formatter, "invalid Gaggle manager bind address: {error}")
            }
            ManagerError::Io(error) => write!(formatter, "failed to bind Gaggle manager: {error}"),
            ManagerError::Transport(error) => {
                write!(formatter, "Gaggle manager transport failed: {error}")
            }
        }
    }
}

impl std::error::Error for ManagerError {}

impl From<std::net::AddrParseError> for ManagerError {
    fn from(error: std::net::AddrParseError) -> Self {
        ManagerError::InvalidBindAddress(error)
    }
}

impl From<std::io::Error> for ManagerError {
    fn from(error: std::io::Error) -> Self {
        ManagerError::Io(error)
    }
}

impl From<tonic::transport::Error> for ManagerError {
    fn from(error: tonic::transport::Error) -> Self {
        ManagerError::Transport(error)
    }
}

#[derive(Debug)]
struct ManagerState {
    expect_workers: usize,
    load_test_hash: u64,
    no_hash_check: bool,
    effective_config: EffectiveWorkerConfiguration,
    workers: RwLock<HashMap<String, WorkerConnection>>,
    all_workers_registered: Notify,
    accepted_metrics: AtomicUsize,
    metric_streams: AtomicUsize,
    all_metric_streams_received: Notify,
    metrics: RwLock<Vec<GooseMetric>>,
    completed_workers: RwLock<HashSet<String>>,
    all_workers_completed: Notify,
}

#[derive(Debug)]
struct WorkerConnection {
    commands_tx: mpsc::Sender<Result<pb::ManagerCommand, Status>>,
}

fn manager_command(command: pb::manager_command::Command) -> pb::ManagerCommand {
    pb::ManagerCommand {
        command: command as i32,
        config: None,
    }
}

/// Minimal Gaggle Manager control-plane service.
#[derive(Debug)]
pub struct Manager {
    state: Arc<ManagerState>,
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
            state: Arc::new(ManagerState {
                expect_workers,
                load_test_hash,
                no_hash_check,
                effective_config,
                workers: RwLock::new(HashMap::new()),
                all_workers_registered: Notify::new(),
                accepted_metrics: AtomicUsize::new(0),
                metric_streams: AtomicUsize::new(0),
                all_metric_streams_received: Notify::new(),
                metrics: RwLock::new(Vec::new()),
                completed_workers: RwLock::new(HashSet::new()),
                all_workers_completed: Notify::new(),
            }),
        }
    }

    pub async fn connected_workers_count(&self) -> usize {
        self.state.workers.read().await.len()
    }

    pub fn accepted_metrics_count(&self) -> usize {
        self.state.accepted_metrics.load(Ordering::Relaxed)
    }

    pub async fn take_metrics(&self) -> Vec<GooseMetric> {
        std::mem::take(&mut *self.state.metrics.write().await)
    }

    pub async fn wait_for_expected_workers(&self) {
        loop {
            if self.connected_workers_count().await >= self.state.expect_workers {
                return;
            }
            self.state.all_workers_registered.notified().await;
        }
    }

    pub async fn wait_for_worker_metric_streams(&self) {
        loop {
            if self.state.metric_streams.load(Ordering::Relaxed) >= self.state.expect_workers {
                return;
            }
            self.state.all_metric_streams_received.notified().await;
        }
    }

    pub async fn wait_for_worker_completion(&self) {
        loop {
            if self.state.completed_workers.read().await.len() >= self.state.expect_workers {
                return;
            }
            self.state.all_workers_completed.notified().await;
        }
    }

    pub async fn shutdown_workers(&self) {
        let workers = self.state.workers.read().await;
        for worker in workers.values() {
            let _ = worker
                .commands_tx
                .send(Ok(manager_command(pb::manager_command::Command::Shutdown)))
                .await;
        }
    }

    pub async fn run_workers(&self) {
        let workers = self.state.workers.read().await;
        for worker in workers.values() {
            let _ = worker
                .commands_tx
                .send(Ok(manager_command(pb::manager_command::Command::Run)))
                .await;
        }
    }
}

impl Clone for Manager {
    fn clone(&self) -> Self {
        Manager {
            state: self.state.clone(),
        }
    }
}

/// Serve a Manager until all expected Workers have registered.
pub async fn serve_manager_until_registered(
    manager: Manager,
    bind_host: &str,
    bind_port: u16,
) -> Result<(), ManagerError> {
    let address: SocketAddr = format!("{bind_host}:{bind_port}").parse()?;
    let listener = TcpListener::bind(address).await?;
    let incoming = TcpListenerStream::new(listener);
    let server_manager = manager.clone();
    let wait_manager = manager.clone();

    Server::builder()
        .add_service(pb::gaggle_server::GaggleServer::new(server_manager))
        .serve_with_incoming_shutdown(incoming, async move {
            wait_manager.wait_for_expected_workers().await;
            wait_manager.run_workers().await;
            wait_manager.wait_for_worker_completion().await;
            wait_manager.wait_for_worker_metric_streams().await;
            wait_manager.shutdown_workers().await;
        })
        .await?;

    Ok(())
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

        if !self.state.no_hash_check && request.load_test_hash != self.state.load_test_hash {
            return Err(Status::invalid_argument(format!(
                "worker load-test hash mismatch: expected {}, got {}",
                self.state.load_test_hash, request.load_test_hash
            )));
        }

        let mut workers = self.state.workers.write().await;
        if workers.contains_key(&request.worker_id) {
            return Err(Status::already_exists(format!(
                "worker already registered: {}",
                request.worker_id
            )));
        }
        if workers.len() >= self.state.expect_workers {
            return Err(Status::resource_exhausted(
                "all expected workers are already registered",
            ));
        }

        let worker_index = workers.len() as u32;
        let (tx, rx) = mpsc::channel(8);
        workers.insert(
            request.worker_id,
            WorkerConnection {
                commands_tx: tx.clone(),
            },
        );
        if workers.len() >= self.state.expect_workers {
            self.state.all_workers_registered.notify_waiters();
        }
        drop(workers);

        let mut config = self.state.effective_config.clone();
        config.worker_index = worker_index;
        let prepare = pb::ManagerCommand {
            command: pb::manager_command::Command::Prepare as i32,
            config: Some(config.into()),
        };

        tx.send(Ok(prepare))
            .await
            .map_err(|_| Status::internal("failed to queue prepare command"))?;

        Ok(Response::new(ReceiverStream::new(rx)))
    }

    async fn stream_metrics(
        &self,
        request: Request<tonic::Streaming<pb::WorkerMetric>>,
    ) -> Result<Response<pb::StreamMetricsResponse>, Status> {
        let mut stream = request.into_inner();
        let mut accepted_metrics = 0;
        let mut worker_metrics = Vec::new();

        while let Some(metric) = stream.next().await {
            let metric = GooseMetric::try_from(metric?).map_err(|error| {
                Status::invalid_argument(format!("invalid worker metric: {error}"))
            })?;
            worker_metrics.push(metric);
            accepted_metrics += 1;
        }

        self.state.metrics.write().await.extend(worker_metrics);
        self.state
            .accepted_metrics
            .fetch_add(accepted_metrics, Ordering::Relaxed);
        if self.state.metric_streams.fetch_add(1, Ordering::Relaxed) + 1
            >= self.state.expect_workers
        {
            self.state.all_metric_streams_received.notify_waiters();
        }

        Ok(Response::new(pb::StreamMetricsResponse {
            accepted_metrics: accepted_metrics as u64,
        }))
    }

    async fn send_status(
        &self,
        request: Request<pb::WorkerStatus>,
    ) -> Result<Response<pb::Empty>, Status> {
        let status = request.into_inner();
        if status.phase == "completed" {
            let mut completed_workers = self.state.completed_workers.write().await;
            completed_workers.insert(status.worker_id);
            if completed_workers.len() >= self.state.expect_workers {
                self.state.all_workers_completed.notify_waiters();
            }
        }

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
    use tokio::net::TcpListener;
    use tokio_stream::wrappers::TcpListenerStream;
    use tokio_stream::StreamExt;
    use tonic::transport::Server;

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
            iterations: 0,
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
        assert_eq!(first.config.users, 10);
        assert_eq!(first.config.host, "http://localhost");
        assert!(first.config.no_reset_metrics);
    }

    #[tokio::test]
    async fn gaggle_worker_registration_surfaces_manager_rejections() {
        let endpoint = spawn_manager_server(manager(1, false)).await;

        let error = match register_worker_with_manager(
            endpoint,
            "worker-1".to_string(),
            LOAD_TEST_HASH + 1,
        )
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
        let error =
            match register_worker_with_manager(endpoint, "worker-2".to_string(), LOAD_TEST_HASH)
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
        let metrics = vec![GooseMetric::Scenario(scenario_metric())];

        let accepted_metrics = stream_worker_metrics_to_manager(endpoint, metrics)
            .await
            .expect("worker metrics should stream to real manager");

        assert_eq!(accepted_metrics, 1);
        assert_eq!(manager.accepted_metrics_count(), 1);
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
