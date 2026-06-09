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
use std::time::Duration;

use crate::config::DEFAULT_GAGGLE_TIMEOUT_SECONDS;
use crate::metrics::{GooseMetric, GooseMetrics};
use tokio::net::TcpListener;
use tokio::sync::{mpsc, Notify, RwLock};
use tokio::time::Instant;
use tokio_stream::{wrappers::ReceiverStream, wrappers::TcpListenerStream, StreamExt};
use tonic::transport::Server;
use tonic::{Request, Response, Status};

pub mod pb {
    tonic::include_proto!("gaggle");
}

mod protocol;

/// Gaggle protocol version supported by this implementation.
pub const PROTOCOL_VERSION: u32 = 1;
const DEFAULT_MANAGER_LIFECYCLE_TIMEOUT: Duration =
    Duration::from_secs(DEFAULT_GAGGLE_TIMEOUT_SECONDS as u64);
const METRIC_STREAM_FLUSH_INTERVAL: usize = 1_024;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ManagerStage {
    /// Manager is waiting for the required number of workers to register.
    WaitingForWorkers,
    /// All workers registered, load test is active.
    Running,
    /// Test is stopping, waiting for all workers to report as 'completed'.
    Stopping,
    /// All workers completed, waiting for all metric streams to finish.
    Aggregating,
    /// Final metrics aggregated, manager is shutting down.
    Finished,
}

impl fmt::Display for ManagerStage {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            ManagerStage::WaitingForWorkers => write!(formatter, "worker registration"),
            ManagerStage::Running => write!(formatter, "running"),
            ManagerStage::Stopping => write!(formatter, "worker completion"),
            ManagerStage::Aggregating => write!(formatter, "worker metric streams"),
            ManagerStage::Finished => write!(formatter, "finished"),
        }
    }
}

#[derive(Debug)]
enum ManagerEvent {
    /// A new worker has registered.
    WorkerRegistered(String),
    /// A worker has reported a status update.
    WorkerStatus(pb::WorkerStatus),
    /// A worker metric stream has finished.
    MetricStreamEnded(String),
    /// A worker has reported a fatal failure.
    WorkerFailed(String, String), // worker_id, error
    /// External command to stop the test.
    #[allow(dead_code)]
    Stop,
}

#[derive(Debug)]
enum AggregatorMessage {
    Metrics(Vec<GooseMetric>),
    StreamEnd(String),
}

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
    LifecycleTimeout {
        stage: &'static str,
        expected_workers: usize,
        observed_workers: usize,
        timeout: Duration,
    },
    WorkerFailed(String),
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
            ManagerError::LifecycleTimeout {
                stage,
                expected_workers,
                observed_workers,
                timeout,
            } => write!(
                formatter,
                "Gaggle manager timed out waiting for {stage}: no worker progress observed for {timeout:?}; {observed_workers}/{expected_workers} worker(s) observed"
            ),
            ManagerError::WorkerFailed(error) => write!(formatter, "Gaggle worker failed: {error}"),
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
    metrics: RwLock<GooseMetrics>,
    completed_workers: RwLock<HashSet<String>>,
    all_workers_completed: Notify,
    worker_failure: RwLock<Option<String>>,
    metrics_tx: mpsc::Sender<AggregatorMessage>,
    stage: RwLock<ManagerStage>,
    events_tx: mpsc::Sender<ManagerEvent>,
    progress_events: AtomicUsize,
    progress_changed: Notify,
}

#[derive(Debug)]
struct WorkerConnection {
    commands_tx: mpsc::Sender<Result<pb::ManagerCommand, Status>>,
    last_status: Option<pb::WorkerStatus>,
    last_seen: Option<Instant>,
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
        metrics: GooseMetrics,
    ) -> Self {
        effective_config.worker_count = expect_workers as u32;

        let (metrics_tx, mut metrics_rx) = mpsc::channel(1024);
        let (events_tx, mut events_rx) = mpsc::channel(1024);

        let state = Arc::new(ManagerState {
            expect_workers,
            load_test_hash,
            no_hash_check,
            effective_config,
            workers: RwLock::new(HashMap::new()),
            all_workers_registered: Notify::new(),
            accepted_metrics: AtomicUsize::new(0),
            metric_streams: AtomicUsize::new(0),
            all_metric_streams_received: Notify::new(),
            metrics: RwLock::new(metrics),
            completed_workers: RwLock::new(HashSet::new()),
            all_workers_completed: Notify::new(),
            worker_failure: RwLock::new(None),
            metrics_tx,
            stage: RwLock::new(ManagerStage::WaitingForWorkers),
            events_tx,
            progress_events: AtomicUsize::new(0),
            progress_changed: Notify::new(),
        });

        let state_clone = state.clone();
        tokio::spawn(async move {
            while let Some(msg) = metrics_rx.recv().await {
                match msg {
                    AggregatorMessage::Metrics(worker_metrics) => {
                        let mut metrics = state_clone.metrics.write().await;
                        for metric in worker_metrics {
                            metrics.aggregate_gaggle_worker_metric(
                                metric,
                                state_clone.effective_config.no_metrics,
                                state_clone.effective_config.no_transaction_metrics,
                                state_clone.effective_config.no_scenario_metrics,
                                state_clone.effective_config.no_status_codes,
                            );
                        }
                        state_clone.progress_events.fetch_add(1, Ordering::Relaxed);
                        state_clone.progress_changed.notify_waiters();
                    }
                    AggregatorMessage::StreamEnd(worker_id) => {
                        let _ = state_clone
                            .events_tx
                            .send(ManagerEvent::MetricStreamEnded(worker_id))
                            .await;
                    }
                }
            }
        });

        let manager = Manager {
            state: state.clone(),
        };
        tokio::spawn(async move {
            while let Some(event) = events_rx.recv().await {
                if let Err(e) = manager.handle_event(event).await {
                    error!("Gaggle manager state machine error: {e}");
                    break;
                }
            }
        });

        Manager { state }
    }

    async fn handle_event(&self, event: ManagerEvent) -> Result<(), ManagerError> {
        let current_stage = *self.state.stage.read().await;

        match event {
            ManagerEvent::WorkerRegistered(worker_id) => {
                info!("worker {worker_id} registered");
                self.record_progress();
                if current_stage == ManagerStage::WaitingForWorkers {
                    let count = self.connected_workers_count().await;
                    if count >= self.state.expect_workers {
                        self.state.all_workers_registered.notify_waiters();
                    }
                }
            }
            ManagerEvent::WorkerStatus(status) => {
                debug!(
                    "worker {} reported phase: {}",
                    status.worker_id, status.phase
                );
                self.record_progress();
                let mut workers = self.state.workers.write().await;
                if let Some(worker) = workers.get_mut(&status.worker_id) {
                    worker.last_seen = Some(Instant::now());
                    if status.phase == "completed" {
                        let mut completed_workers = self.state.completed_workers.write().await;
                        completed_workers.insert(status.worker_id.clone());
                        if completed_workers.len() >= self.state.expect_workers {
                            self.state.all_workers_completed.notify_waiters();
                        }
                    }
                    worker.last_status = Some(status);
                }
            }
            ManagerEvent::MetricStreamEnded(worker_id) => {
                debug!("worker {worker_id} metric stream ended");
                self.record_progress();
                let count = self.state.metric_streams.fetch_add(1, Ordering::Relaxed) + 1;
                if count >= self.state.expect_workers {
                    self.state.all_metric_streams_received.notify_waiters();
                }
            }
            ManagerEvent::WorkerFailed(worker_id, error) => {
                let message = format!("worker {worker_id} failed: {error}");
                error!("{message}");
                self.record_progress();
                self.record_worker_failure(message).await;
            }
            ManagerEvent::Stop => {
                info!("stopping Gaggle cluster");
                self.record_progress();
                self.shutdown_workers().await;
            }
        }

        Ok(())
    }

    fn record_progress(&self) {
        self.state.progress_events.fetch_add(1, Ordering::Relaxed);
        self.state.progress_changed.notify_waiters();
    }

    fn progress_count(&self) -> usize {
        self.state.progress_events.load(Ordering::Relaxed)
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

    pub async fn take_metrics(&self) -> GooseMetrics {
        std::mem::take(&mut *self.state.metrics.write().await)
    }

    pub fn retained_worker_metrics_count(&self) -> usize {
        0
    }

    async fn completed_workers_count_for_stage(&self, stage: ManagerStage) -> usize {
        match stage {
            ManagerStage::WaitingForWorkers => self.connected_workers_count().await,
            ManagerStage::Stopping => self.state.completed_workers.read().await.len(),
            ManagerStage::Aggregating => self.state.metric_streams.load(Ordering::Relaxed),
            _ => 0,
        }
    }

    async fn stage_complete(&self, stage: ManagerStage) -> bool {
        match stage {
            ManagerStage::WaitingForWorkers => {
                self.connected_workers_count().await >= self.state.expect_workers
            }
            ManagerStage::Stopping => {
                self.state.completed_workers.read().await.len() >= self.state.expect_workers
            }
            ManagerStage::Aggregating => {
                self.state.metric_streams.load(Ordering::Relaxed) >= self.state.expect_workers
            }
            ManagerStage::Running | ManagerStage::Finished => true,
        }
    }

    async fn timeout_error(&self, stage: ManagerStage, timeout: Duration) -> ManagerError {
        ManagerError::LifecycleTimeout {
            stage: match stage {
                ManagerStage::WaitingForWorkers => "worker registration",
                ManagerStage::Stopping => "worker completion",
                ManagerStage::Aggregating => "worker metric streams",
                _ => "unknown",
            },
            expected_workers: self.state.expect_workers,
            observed_workers: self.completed_workers_count_for_stage(stage).await,
            timeout,
        }
    }

    async fn worker_failure(&self) -> Option<String> {
        self.state.worker_failure.read().await.clone()
    }

    async fn record_worker_failure(&self, error: String) {
        let mut worker_failure = self.state.worker_failure.write().await;
        if worker_failure.is_none() {
            *worker_failure = Some(error);
            self.state.all_workers_registered.notify_waiters();
            self.state.all_workers_completed.notify_waiters();
            self.state.all_metric_streams_received.notify_waiters();
        }
    }

    pub async fn wait_for_expected_workers(&self) -> Result<(), ManagerError> {
        loop {
            if let Some(error) = self.worker_failure().await {
                return Err(ManagerError::WorkerFailed(error));
            }
            if self.connected_workers_count().await >= self.state.expect_workers {
                return Ok(());
            }
            self.state.all_workers_registered.notified().await;
        }
    }

    pub async fn wait_for_worker_metric_streams(&self) -> Result<(), ManagerError> {
        loop {
            if let Some(error) = self.worker_failure().await {
                return Err(ManagerError::WorkerFailed(error));
            }
            if self.state.metric_streams.load(Ordering::Relaxed) >= self.state.expect_workers {
                return Ok(());
            }
            self.state.all_metric_streams_received.notified().await;
        }
    }

    pub async fn wait_for_worker_completion(&self) -> Result<(), ManagerError> {
        loop {
            if let Some(error) = self.worker_failure().await {
                return Err(ManagerError::WorkerFailed(error));
            }
            if self.state.completed_workers.read().await.len() >= self.state.expect_workers {
                return Ok(());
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

    pub async fn run_workers(&self) -> Result<(), ManagerError> {
        let workers = self.state.workers.read().await;
        for (worker_id, worker) in workers.iter() {
            worker
                .commands_tx
                .send(Ok(manager_command(pb::manager_command::Command::Run)))
                .await
                .map_err(|_| {
                    ManagerError::WorkerFailed(format!(
                        "failed to send run command to worker {worker_id}"
                    ))
                })?;
        }
        Ok(())
    }

    async fn aggregate_worker_metrics(&self, worker_metrics: Vec<GooseMetric>) {
        if worker_metrics.is_empty() {
            return;
        }

        let _ = self
            .state
            .metrics_tx
            .send(AggregatorMessage::Metrics(worker_metrics))
            .await;
    }
}

async fn wait_for_stage(
    manager: &Manager,
    stage: ManagerStage,
    timeout: Duration,
) -> Result<(), ManagerError> {
    loop {
        if let Some(error) = manager.worker_failure().await {
            return Err(ManagerError::WorkerFailed(error));
        }
        if manager.stage_complete(stage).await {
            return Ok(());
        }

        let progress_count = manager.progress_count();
        let progress_changed = manager.state.progress_changed.notified();
        match tokio::time::timeout(timeout, progress_changed).await {
            Ok(()) => {}
            Err(_) => {
                if manager.progress_count() == progress_count
                    && !manager.stage_complete(stage).await
                {
                    return Err(manager.timeout_error(stage, timeout).await);
                }
            }
        }
    }
}

async fn run_manager_lifecycle(manager: Manager, timeout: Duration) -> Result<(), ManagerError> {
    let result = async {
        wait_for_stage(&manager, ManagerStage::WaitingForWorkers, timeout).await?;

        {
            let mut stage = manager.state.stage.write().await;
            *stage = ManagerStage::Running;
        }
        manager.run_workers().await?;

        wait_for_stage(&manager, ManagerStage::Stopping, timeout).await?;

        {
            let mut stage = manager.state.stage.write().await;
            *stage = ManagerStage::Aggregating;
        }
        wait_for_stage(&manager, ManagerStage::Aggregating, timeout).await?;

        {
            let mut stage = manager.state.stage.write().await;
            *stage = ManagerStage::Finished;
        }

        Ok(())
    }
    .await;

    manager.shutdown_workers().await;
    result
}

impl Clone for Manager {
    fn clone(&self) -> Self {
        Manager {
            state: self.state.clone(),
        }
    }
}

/// Serve a Manager through the full Worker lifecycle.
pub async fn serve_manager(
    manager: Manager,
    bind_host: &str,
    bind_port: u16,
) -> Result<(), ManagerError> {
    serve_manager_with_timeout(
        manager,
        bind_host,
        bind_port,
        DEFAULT_MANAGER_LIFECYCLE_TIMEOUT,
    )
    .await
}

/// Serve a Manager with a bounded lifecycle timeout.
pub async fn serve_manager_with_timeout(
    manager: Manager,
    bind_host: &str,
    bind_port: u16,
    lifecycle_timeout: Duration,
) -> Result<(), ManagerError> {
    let address: SocketAddr = format!("{bind_host}:{bind_port}").parse()?;
    let listener = TcpListener::bind(address).await?;
    let incoming = TcpListenerStream::new(listener);
    let server_manager = manager.clone();
    let wait_manager = manager.clone();

    let mut server = tokio::spawn(async move {
        Server::builder()
            .add_service(pb::gaggle_server::GaggleServer::new(server_manager))
            .serve_with_incoming(incoming)
            .await
    });

    tokio::select! {
        lifecycle_result = run_manager_lifecycle(wait_manager, lifecycle_timeout) => {
            server.abort();
            let _ = server.await;
            lifecycle_result?;
        }
        server_result = &mut server => {
            match server_result {
                Ok(Ok(())) => {
                    return Err(ManagerError::WorkerFailed(
                        "manager server stopped before lifecycle completed".to_string(),
                    ));
                }
                Ok(Err(error)) => return Err(ManagerError::Transport(error)),
                Err(error) => {
                    return Err(ManagerError::WorkerFailed(format!(
                        "manager server task failed: {error}"
                    )));
                }
            }
        }
    }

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
            request.worker_id.clone(),
            WorkerConnection {
                commands_tx: tx.clone(),
                last_status: None,
                last_seen: Some(Instant::now()),
            },
        );
        let worker_id = request.worker_id;
        drop(workers);

        let _ = self
            .state
            .events_tx
            .send(ManagerEvent::WorkerRegistered(worker_id))
            .await;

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
        let mut worker_metrics = Vec::with_capacity(METRIC_STREAM_FLUSH_INTERVAL);

        while let Some(metric) = stream.next().await {
            let metric = match metric {
                Ok(metric) => metric,
                Err(error) => {
                    let message = format!("worker metric stream failed: {error}");
                    self.record_worker_failure(message.clone()).await;
                    return Err(Status::internal(message));
                }
            };
            let metric = match GooseMetric::try_from(metric) {
                Ok(metric) => metric,
                Err(error) => {
                    let message = format!("invalid worker metric: {error}");
                    self.record_worker_failure(message.clone()).await;
                    return Err(Status::invalid_argument(message));
                }
            };
            worker_metrics.push(metric);
            accepted_metrics += 1;

            if worker_metrics.len() >= METRIC_STREAM_FLUSH_INTERVAL {
                self.aggregate_worker_metrics(std::mem::take(&mut worker_metrics))
                    .await;
            }
        }

        self.aggregate_worker_metrics(worker_metrics).await;
        self.state
            .accepted_metrics
            .fetch_add(accepted_metrics, Ordering::Relaxed);

        let _ = self
            .state
            .metrics_tx
            .send(AggregatorMessage::StreamEnd("unknown".to_string()))
            .await;

        Ok(Response::new(pb::StreamMetricsResponse {
            accepted_metrics: accepted_metrics as u64,
        }))
    }

    async fn send_status(
        &self,
        request: Request<pb::WorkerStatus>,
    ) -> Result<Response<pb::Empty>, Status> {
        let status = request.into_inner();
        if status.phase == "failed" || !status.last_error.is_empty() {
            let error = if status.last_error.is_empty() {
                format!("worker {} reported failure", status.worker_id)
            } else {
                format!(
                    "worker {} reported failure: {}",
                    status.worker_id, status.last_error
                )
            };
            let _ = self
                .state
                .events_tx
                .send(ManagerEvent::WorkerFailed(status.worker_id, error))
                .await;
        } else {
            let _ = self
                .state
                .events_tx
                .send(ManagerEvent::WorkerStatus(status))
                .await;
        }

        Ok(Response::new(pb::Empty {}))
    }

    async fn get_gaggle_status(
        &self,
        _request: Request<pb::Empty>,
    ) -> Result<Response<pb::GaggleStatusResponse>, Status> {
        let stage = self.state.stage.read().await.to_string();
        let workers = self.state.workers.read().await;
        let mut worker_statuses = Vec::new();

        for (worker_id, worker) in workers.iter() {
            if let Some(status) = &worker.last_status {
                worker_statuses.push(status.clone());
            } else {
                // If we haven't received a status update yet, provide a minimal one.
                worker_statuses.push(pb::WorkerStatus {
                    worker_id: worker_id.clone(),
                    active_users: 0,
                    total_users: 0,
                    completed_users: 0,
                    phase: "starting".to_string(),
                    last_error: String::new(),
                });
            }
        }

        Ok(Response::new(pb::GaggleStatusResponse {
            stage,
            workers: worker_statuses,
        }))
    }
}

#[cfg(test)]
mod tests;
