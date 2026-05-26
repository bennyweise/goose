//! Gaggle distributed load-test protocol support.
//!
//! This module intentionally starts with only protobuf bindings and lossless metric
//! conversion. Manager/Worker runtime wiring is built on top of these conversions.

use std::collections::{HashMap, HashSet};
use std::fmt;
use std::net::SocketAddr;
use std::sync::{
    atomic::{AtomicUsize, Ordering},
    Arc,
};

use crate::metrics::GooseMetric;
use tokio::net::TcpListener;
use tokio::sync::{mpsc, Notify, RwLock};
use tokio_stream::{wrappers::ReceiverStream, wrappers::TcpListenerStream, StreamExt};
use tonic::transport::Server;
use tonic::{Request, Response, Status};

pub mod pb {
    tonic::include_proto!("gaggle");
}

mod protocol;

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

    fn users_for_worker(&self, worker_index: u32) -> u64 {
        let total_users = self.state.effective_config.users;
        let worker_count = self.state.expect_workers as u64;
        let base_users = total_users / worker_count;
        let remainder = total_users % worker_count;

        if worker_index as u64 >= remainder {
            base_users
        } else {
            base_users + 1
        }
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
        config.users = self.users_for_worker(worker_index);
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

#[cfg(test)]
mod tests;
