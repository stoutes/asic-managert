use std::{
    collections::{HashMap, HashSet},
    sync::Arc,
    time::Duration,
};

use axum::{
    extract::{Query, State as AxumState},
    response::IntoResponse,
    routing::{get, post},
    Json, Router,
};
use reqwest::Client;
use serde::{Deserialize, Serialize};
use thiserror::Error;
use tokio::{sync::Mutex, time::sleep};
use tracing::{debug, error, info, warn};
use tracing_subscriber::EnvFilter;
use tower_http::cors::{CorsLayer, Any};

// ---------------------------------------------------------------------------
// Enum State,Asic Error and structs (asic and stateResponse)
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum State {
    Initializing,
    Working,
    Idle,
    Restarting,
    Errored,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct Asic {
    #[serde(rename = "serial")]
    pub id: String,
    pub ip: String,
    pub mac: String,
}

#[derive(Debug, Deserialize, Serialize)]
pub struct StateResponse {
    pub state: State,
}

// ---------------------------------------------------------------------------
// Errors
// ---------------------------------------------------------------------------

#[derive(Debug, Error)]
pub enum AsicError {
    #[error("network error after retries: {0}")]
    Network(#[from] reqwest::Error),

    #[error("asic {id} is in an unrecoverable errored state")]
    Unrecoverable { id: String },

    #[error("operation cancelled")]
    Cancelled,

    #[error("multiple ASICs failed: {0:?}")]
    Partial(Vec<String>),
}

// ---------------------------------------------------------------------------
// Mock server state
// ---------------------------------------------------------------------------

#[derive(Clone)]
struct MockNodes {
    /// Map of ASIC id -> (Asic metadata, current State)
    asics: Arc<Mutex<HashMap<String, (Asic, State)>>>,
    unrecoverable: Arc<HashSet<String>>,
    proxy_client: ProxyClient,
}

impl MockNodes {
    fn new() -> Self {
        let mut map = HashMap::new();

        let entries = vec![
            ("asic-001", "192.168.1.1", "AA:BB:CC:DD:EE:01", "SN001", State::Working),
            ("asic-002", "192.168.1.2", "AA:BB:CC:DD:EE:02", "SN002", State::Idle),
            ("asic-003", "192.168.1.3", "AA:BB:CC:DD:EE:03", "SN003", State::Errored),
            ("asic-004", "192.168.1.4", "AA:BB:CC:DD:EE:04", "SN004", State::Errored),
        ];

        for (id, ip, mac,_serial, state) in entries {
            let asic = Asic {
                id: id.to_string(),
                ip: ip.to_string(),
                mac: mac.to_string(),
            };
            map.insert(id.to_string(), (asic, state));
        }

        Self {
            asics: Arc::new(Mutex::new(map)),
            unrecoverable: Arc::new(
                ["asic-004"]
                    .iter()
                    .map(|s| s.to_string())
                    .collect(),
            ),
            proxy_client: ProxyClient::new(proxy_base()),
        }
    }

    pub fn client(&self) -> &ProxyClient {
        &self.proxy_client
    }
}

// ---------------------------------------------------------------------------
// Mock server handlers
// ---------------------------------------------------------------------------

/// GET /api/v1/asics/scan
/// Returns all known ASICs (simulates a network sweep).
async fn handle_scan(AxumState(state): AxumState<MockNodes>) -> impl IntoResponse {
    let asics = state.asics.lock().await;
    let result: Vec<Asic> = asics.values().map(|(a, _)| a.clone()).collect();
    Json(result)
}

#[derive(Deserialize)]
struct IdQuery {
    id: String,
}

/// GET /api/v1/asics/state?id=<id>
async fn handle_get_state(
    AxumState(state): AxumState<MockNodes>,
    Query(q): Query<IdQuery>,
) -> impl IntoResponse {
    let asics = state.asics.lock().await;
    match asics.get(&q.id) {
        Some((_, state)) => Json(StateResponse {
            state: state.clone(),
        }).into_response(),
        None => (
            axum::http::StatusCode::NOT_FOUND,
            format!("unknown ASIC: {}", q.id),
        ).into_response(),
    }
}

#[derive(Deserialize)]
struct CommandBody{
    id: String,
}

/// POST /api/v1/asics/pause  { "id": "..." }
async fn handle_pause(
    AxumState(state): AxumState<MockNodes>,
    Json(body): Json<CommandBody >,
) -> impl IntoResponse {
    let mut asics = state.asics.lock().await;
    match asics.get_mut(&body.id) {
        Some((_, state)) => {
            info!(asic = %body.id, "pausing ASIC");
            *state = State::Idle;
            axum::http::StatusCode::OK.into_response()
        }
        None => (
            axum::http::StatusCode::NOT_FOUND,
            format!("unknown ASIC: {}", body.id),
        )
            .into_response(),
    }
}

/// POST /api/v1/asics/resume  { "id": "..." }
async fn handle_resume(
    AxumState(state): AxumState<MockNodes>,
    Json(body): Json<CommandBody >,
) -> impl IntoResponse {
    let mut asics = state.asics.lock().await;
    match asics.get_mut(&body.id) {
        Some((_, state)) => {
            info!(asic = %body.id, "resuming ASIC");
            *state = State::Working;
            axum::http::StatusCode::OK.into_response()
        }
        None => (
            axum::http::StatusCode::NOT_FOUND,
            format!("unknown ASIC: {}", body.id),
        )
            .into_response(),
    }
}

/// POST /api/v1/asics/restart  { "id": "..." }
/// Simulates: Errored -> Restarting -> Initializing -> Idle, over ~10 s.
async fn handle_restart(
    AxumState(nodes): AxumState<MockNodes>,
    Json(body): Json<CommandBody >,
) -> impl IntoResponse {
    info!(id = %body.id, is_unrecoverable = nodes.unrecoverable.contains(&body.id), "restart requested");
    let mut asics = nodes.asics.lock().await;
    match asics.get_mut(&body.id) {
        Some((_, state)) => {
            if nodes.unrecoverable.contains(&body.id) {
                *state = State::Restarting;
                let nodes2 = nodes.clone();  // cloning MockNodes, not State
                let id = body.id.clone();
                tokio::spawn(async move {
                    sleep(Duration::from_secs(4)).await;
                    let mut asics = nodes2.asics.lock().await;
                    if let Some((_, s)) = asics.get_mut(&id) {
                        *s = State::Errored;
                    }
                });
            } else {
                *state = State::Restarting;
                let nodes2 = nodes.clone();
                let id = body.id.clone();
                tokio::spawn(async move {
                    sleep(Duration::from_secs(4)).await;
                    let mut asics = nodes2.asics.lock().await;
                    if let Some((_, s)) = asics.get_mut(&id) {
                        *s = State::Initializing;
                    }
                    drop(asics);

                    sleep(Duration::from_secs(6)).await;
                    let mut asics = nodes2.asics.lock().await;
                    if let Some((_, s)) = asics.get_mut(&id) {
                        *s = State::Idle;
                    }
                });
            }

            axum::http::StatusCode::OK.into_response()
        }
        None => (
            axum::http::StatusCode::NOT_FOUND,
            format!("unknown ASIC: {}", body.id),
        )
            .into_response(),
    }
}

/// POST /api/v1/asics/terminate  { "id": "..." }
/// Removes the ASIC from the mock registry entirely.
async fn handle_terminate(
    AxumState(state): AxumState<MockNodes>,
    Json(body): Json<CommandBody >,
) -> impl IntoResponse {
    let mut asics = state.asics.lock().await;
    match asics.remove(&body.id) {
        Some(_) => {
            info!(asic = %body.id, "ASIC terminated and removed from registry");
            axum::http::StatusCode::OK.into_response()
        }
        None => (
            axum::http::StatusCode::NOT_FOUND,
            format!("unknown ASIC: {}", body.id),
        )
            .into_response(),
    }
}

/// POST /api/v1/tasks/ramp-down-all
async fn handle_ramp_down_all(AxumState(state): AxumState<MockNodes>) -> impl IntoResponse {
    let client = ProxyClient::new(proxy_base());
    tokio::spawn(async move {
        match ramp_down_all(&client).await {
            Ok(()) => info!("ramp down all complete"),
            Err(e) => error!("ramp down all failed: {e}"),
        }
    });
    axum::http::StatusCode::ACCEPTED
}

/// POST /api/v1/tasks/ramp-up-all
async fn handle_ramp_up_all(AxumState(state): AxumState<MockNodes>) -> impl IntoResponse {
    let client = ProxyClient::new(proxy_base());
    tokio::spawn(async move {
        match ramp_up_all(&client).await {
            Ok(()) => info!("ramp up all complete"),
            Err(e) => error!("ramp up all failed: {e}"),
        }
    });
    axum::http::StatusCode::ACCEPTED
}

/// POST /api/v1/tasks/terminate-unrecoverable
async fn handle_terminate_unrecoverable(AxumState(state): AxumState<MockNodes>) -> impl IntoResponse {
    let client = ProxyClient::new(proxy_base());
    tokio::spawn(async move {
        match terminate_unrecoverable(&client).await {
            Ok(()) => info!("terminate unrecoverable complete"),
            Err(e) => error!("cleanup failed: {e}"),
        }
    });
    axum::http::StatusCode::ACCEPTED
}

/// POST /api/v1/tasks/disappear  { "id": "..." }
async fn handle_disappear(
    AxumState(nodes): AxumState<MockNodes>,
    Json(body): Json<CommandBody>,
) -> impl IntoResponse {
    let mut asics = nodes.asics.lock().await;
    match asics.remove(&body.id) {
        Some(_) => {
            info!(asic = %body.id, "ASIC removed from network (simulating disappearance)");
            axum::http::StatusCode::OK.into_response()
        }
        None => (
            axum::http::StatusCode::NOT_FOUND,
            format!("unknown ASIC: {}", body.id),
        )
            .into_response()
    }
}

// ---------------------------------------------------------------------------
// Proxy client
// ---------------------------------------------------------------------------

const STABLE_WINDOW: Duration = Duration::from_secs(15);
const POLL_INTERVAL: Duration = Duration::from_secs(3);
const MAX_RETRIES: u32 = 5;
const INITIAL_BACKOFF: Duration = Duration::from_millis(500);
const MAX_BACKOFF: Duration = Duration::from_secs(10);
//MAX_UNREACHABLE is so a disappeared ASIC doesn't block tokio::spawn task
const MAX_UNREACHABLE: Duration = Duration::from_secs(30);

#[derive(Clone)]
pub struct ProxyClient {
    base: String,
    client: Client,
}

impl ProxyClient {
    pub fn new(base_url: impl Into<String>) -> Self {
        Self {
            base: base_url.into(),
            client: Client::builder()
                .timeout(Duration::from_secs(10))
                .build()
                .expect("failed to build HTTP client"),
        }
    }

    async fn retry(
        &self,
        method: &str,
        url: &str,
        request: reqwest::RequestBuilder,
        body: Option<&serde_json::Value>,
        asic_ip: Option<&str>
    ) -> Result<reqwest::Response, AsicError> {
        let mut backoff = INITIAL_BACKOFF;

        for attempt in 0..MAX_RETRIES {
            let req = match method {
                "GET"  => self.client.get(url),
                "POST" => self.client.post(url).header(request.header("X-ASIC-Address", )),
                _      => unreachable!("unsupported method: {method}"),
            };

            let req = match body {
                Some(b) => req.json(b),
                None    => req,
            };

            let req = match asic_ip {
                Some(ip) => req.header("x-asic-address", ip),
                None     => req,
            };

            match req.send().await {
                Ok(resp) => return Ok(resp),
                Err(e) if attempt < MAX_RETRIES - 1 => {
                    warn!(attempt, error = %e, "proxy call failed, will retry");
                    sleep(backoff).await;
                    backoff = (backoff * 2).min(MAX_BACKOFF);
                }
                Err(e) => return Err(AsicError::Network(e)),
            }
        }
        // Just to satisfy the type checker
        unreachable!()
    }

    pub async fn scan(&self, scan_duration: Duration) -> Result<Vec<Asic>, AsicError> {
        let mut seen: HashMap<String, Asic> = HashMap::new();
        let deadline = tokio::time::Instant::now() + scan_duration;
        let url = format!("{}/api/v1/asics/scan", self.base);

        loop {
            match self.retry("GET", &url, None, None).await {
                Ok(resp) => match resp.json::<Vec<Asic>>().await {
                    Ok(batch) => {
                        for asic in batch {
                            seen.insert(asic.id.clone(), asic);
                        }
                        info!(count = seen.len(), "scan sweep complete");
                    }
                    Err(e) => warn!("failed to deserialize scan response: {e}"),
                },
                Err(e) => warn!("scan sweep failed: {e}"),
            }

            if tokio::time::Instant::now() >= deadline {
                break;
            }

            sleep(Duration::from_secs(2)).await;
        }

        Ok(seen.into_values().collect())
    }

    pub async fn get_state(&self, id: &str, ip: &str) -> Result<State, AsicError> {
        let url = format!("{}/api/v1/asics/state?ip={}", self.base, ip);
        let url2 = self.base.as_str();
        //let request = self.client.post(url2).header("X-ASIC-Address", ip).body("");
        let resp = self.retry("GET", &url,None, None, Some(ip)).await?;
        if !resp.status().is_success() {
            return Err(AsicError::Network(
                resp.error_for_status().unwrap_err()
            ));
        }
        resp.json::<StateResponse>()
            .await
            .map(|r| r.state)
            .map_err(AsicError::Network)
    }

    async fn post_command(&self, path: &str, id: &str, ip: &str) -> Result<(), AsicError> {
        let url = format!("{}{}", self.base, path);
        let body = serde_json::json!({ "id": id });
        let request = self.client.post(url).header("X-ASIC-Address", ip).body("");
        self.retry("POST", &url, request, Some(&body), Some(ip)).await?;
        Ok(())
    }

    pub async fn pause(&self, id: &str, ip: &str) -> Result<(), AsicError> {
        self.post_command("/api/v1/asics/pause", id, ip).await
    }

    pub async fn resume(&self, id: &str, ip: &str) -> Result<(), AsicError> {
        self.post_command("/api/v1/asics/resume", id, ip).await
    }

    pub async fn restart(&self, id: &str, ip: &str) -> Result<(), AsicError> {
        self.post_command("/api/v1/asics/restart", id, ip).await
    }

    pub async fn terminate(&self, id: &str, ip: &str) -> Result<(), AsicError> {
        self.post_command("/api/v1/asics/terminate", id, ip).await
    }
}

// ---------------------------------------------------------------------------
// Task 1 - ramp up/down a single ASIC
// ---------------------------------------------------------------------------

pub async fn ramp_down(client: &ProxyClient, asic: &Asic) -> Result<(), AsicError> {
    ramp_to_state(client, asic, State::Idle).await
}

pub async fn ramp_up(client: &ProxyClient, asic: &Asic) -> Result<(), AsicError> {
    ramp_to_state(client, asic, State::Working).await
}

async fn ramp_to_state(
    client: &ProxyClient,
    asic: &Asic,
    target: State,
) -> Result<(), AsicError> {
    let mut stable_since: Option<tokio::time::Instant> = None;
    let mut unreachable_since: Option<tokio::time::Instant> = None;
    let id = asic.id.as_str();
    let ip = asic.ip.as_str();

    loop {
        let state = match client.get_state(id, ip).await {
            Ok(s) => {
                unreachable_since = None; // Came back online, reset
                s
            }
            Err(e) => {
                let since = unreachable_since.get_or_insert_with(tokio::time::Instant::now);
                if since.elapsed() >= MAX_UNREACHABLE {
                    error!(asic = id, "ASIC unreachable for too long, giving up");
                    return Err(AsicError::Unrecoverable { id: id.to_string() });
                }
                warn!(
                    asic = id,
                    error = %e,
                    unreachable_secs = since.elapsed().as_secs(),
                    "failed to get state, will retry"
                );
                stable_since = None;
                sleep(POLL_INTERVAL).await;
                continue;
            }
        };

        debug!(asic = id, ?state, ?target, "polled state");

        match &state {
            s if *s == target => {
                let since = stable_since.get_or_insert_with(tokio::time::Instant::now);
                let elapsed = since.elapsed();
                if elapsed >= STABLE_WINDOW {
                    info!(asic = id, ?target, "ASIC stable in target state");
                    return Ok(());
                }
                debug!(
                    asic = id,
                    remaining_secs = (STABLE_WINDOW - elapsed).as_secs(),
                    "target state held, waiting for stability window..."
                );
            }

            State::Initializing | State::Restarting => {
                debug!(asic = id, ?state, "transient state, waiting...");
                stable_since = None;
            }

            State::Errored => {
                return Err(AsicError::Unrecoverable { id: id.to_string() });
            }
            // For handling any other states
            // Also if the ASIC is in the opposite actionable state from what we want
            // If you're ramping down and the ASIC is Working -> send pause
            // If you're ramping up and the ASIC is Idle -> send resume
            _ => {
                stable_since = None;
                let cmd_result = if target == State::Idle {
                    client.pause(id, ip).await
                } else {
                    client.resume(id, ip).await
                };
                if let Err(e) = cmd_result {
                    warn!(asic = id, error = %e, "command failed, will retry on next poll");
                }
            }
        }
        // Sleep 3s
        sleep(POLL_INTERVAL).await;
    }
}

// ---------------------------------------------------------------------------
// Task 2 - ramp all ASICs on the network
// ---------------------------------------------------------------------------

pub async fn ramp_down_all(client: &ProxyClient) -> Result<(), AsicError> {
    ramp_all_to_state(client, State::Idle).await
}

pub async fn ramp_up_all(client: &ProxyClient) -> Result<(), AsicError> {
    ramp_all_to_state(client, State::Working).await
}

async fn ramp_all_to_state(
    client: &ProxyClient,
    target: State,
) -> Result<(), AsicError> {
    info!(?target, "scanning network");
    let asics = client.scan(Duration::from_secs(10)).await?;
    info!(count = asics.len(), "scan complete");

    let errors: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
    let mut handles = Vec::with_capacity(asics.len());

    for asic in asics {
        let client = client.clone();
        let target = target.clone();
        let errors = Arc::clone(&errors);

        handles.push(tokio::spawn(async move {
            info!(asic = %asic.id, "starting ramp");
            if let Err(e) = ramp_to_state(&client, &asic, target).await {
                error!(asic = %asic.id, error = %e, "ramp failed");
                errors.lock().await.push(format!("{}: {}", asic.id, e));
            }
        }));
    }

    for handle in handles {
        let _ = handle.await;
    }

    let errs = errors.lock().await;
    if errs.is_empty() {
        Ok(())
    } else {
        Err(AsicError::Partial(errs.clone()))
    }
}

// ---------------------------------------------------------------------------
// Task 3 - identify and terminate unrecoverable ASICs
// ---------------------------------------------------------------------------
pub async fn terminate_unrecoverable(client: &ProxyClient) -> Result<(), AsicError> {
    info!("scanning for errored ASICs");
    let asics = client.scan(Duration::from_secs(30)).await?;

    let mut errored: Vec<Asic> = Vec::new();

    for asic in &asics {
        match client.get_state(&asic.id, &asic.ip).await {
            Ok(State::Errored) => {
                info!(asic = %asic.id, "found errored ASIC");
                errored.push(asic.clone());
            }
            Ok(state) => debug!(asic = %asic.id, ?state, "ASIC not errored, skipping"),
            Err(e) => warn!(asic = %asic.id, error = %e, "could not query state, skipping"),
        }
    }

    if errored.is_empty() {
        info!("no errored ASICs found");
        return Ok(());
    }

    info!(count = errored.len(), "attempting restart on errored ASICs");

    let mut restart_handles = Vec::new();
    for asic in errored.clone() {
        let client = client.clone();
        restart_handles.push(tokio::spawn(async move {
            let recovered = try_recover(&client, &asic).await;
            (asic.id.clone(), recovered)
        }));
    }

    let mut recovered: HashSet<String> = HashSet::new();
    for handle in restart_handles {
        if let Ok((id, true)) = handle.await {
            recovered.insert(id);
        }
    }

    for asic in &errored {
        if recovered.contains(&asic.id) {
            info!(asic = %asic.id, "ASIC recovered, skipping termination");
            continue;
        }
        info!(asic = %asic.id, "ASIC unrecoverable, terminating");
        if let Err(e) = client.terminate(&asic.id, &asic.ip).await {
            error!(asic = %asic.id, error = %e, "failed to terminate unrecoverable ASIC");
        } else {
            info!(asic = %asic.id, "ASIC terminated");
        }
    }

    Ok(())
}

async fn try_recover(client: &ProxyClient, asic: &Asic) -> bool {
    let id = asic.id.as_str();
    let ip = asic.ip.as_str();

    if let Err(e) = client.restart(id, ip).await {
        warn!(asic = id, error = %e, "restart command failed");
        return false;
    }

    let recovery_deadline = tokio::time::Instant::now() + Duration::from_secs(30);

    loop {
        sleep(Duration::from_secs(5)).await;

        if tokio::time::Instant::now() > recovery_deadline {
            warn!(asic = id, "recovery window exceeded");
            return false;
        }

        match client.get_state(id, ip).await {
            Ok(State::Errored) => {
                debug!(asic = id, "still errored after restart");
                return false; //just give up immediately
            }
            Ok(State::Restarting | State::Initializing) => {
                debug!(asic = id, "restarting/initializing, waiting");
            }
            Ok(state) => {
                info!(asic = id, ?state, "ASIC recovered");
                return true;
            }
            Err(e) => {
                warn!(asic = id, error = %e, "state query failed during recovery");
            }
        }
    }
}

// ---------------------------------------------------------------------------
// Entry point
// ---------------------------------------------------------------------------
#[tokio::main]
async fn main() {
    tracing_subscriber::fmt()
        .with_env_filter(EnvFilter::from_default_env())
        .init();

    let cors = CorsLayer::new()
        .allow_origin(Any)
        .allow_methods(Any)
        .allow_headers(Any);

    let state = MockNodes::new();
    let client = state.client().clone();

    let app = Router::new()
        .route("/api/v1/asics/scan",                    get(handle_scan))
        .route("/api/v1/asics/state",                   get(handle_get_state))
        .route("/api/v1/asics/pause",                   post(handle_pause))
        .route("/api/v1/asics/resume",                  post(handle_resume))
        .route("/api/v1/asics/restart",                 post(handle_restart))
        .route("/api/v1/asics/terminate",               post(handle_terminate))
        .route("/api/v1/tasks/ramp-down-all",           post(handle_ramp_down_all))
        .route("/api/v1/tasks/ramp-up-all",             post(handle_ramp_up_all))
        .route("/api/v1/tasks/terminate-unrecoverable", post(handle_terminate_unrecoverable))
        .route("/api/v1/tasks/disappear",               post(handle_disappear))
        .with_state(state)
        .layer(cors);

    let listener = tokio::net::TcpListener::bind("127.0.0.1:19000")
        .await
        .expect("failed to bind to 127.0.0.1:19000");

    info!("mock proxy listening on http://127.0.0.1:19000");

    tokio::spawn(async move {
        axum::serve(listener, app)
            .await
            .expect("server error");
    });

    sleep(Duration::from_millis(100)).await;

    tokio::spawn(print_all_states(client));

    tokio::signal::ctrl_c().await.unwrap();
    info!("shutting down");
}

fn proxy_base() -> String {
    std::env::var("PROXY_BASE_URL")
        .unwrap_or_else(|_| "http://127.0.0.1:19000".to_string())
}

async fn print_all_states(client: ProxyClient) {
    loop {
        sleep(Duration::from_secs(5)).await;
        match client.scan(Duration::from_secs(1)).await {
            Ok(asics) => {
                let mut handles = Vec::with_capacity(asics.len());
                for asic in asics {
                    let client = client.clone();
                    handles.push(tokio::spawn(async move {
                        match client.get_state(&asic.id, &asic.ip).await {
                            Ok(state) => info!(asic = %asic.ip, id=%asic.id, ?state, "status"),
                            Err(e) => warn!(asic = %asic.id, error = %e, "failed to get state"),
                        }
                    }));
                }
                for handle in handles {
                    let _ = handle.await;
                }
            }
            Err(e) => warn!("status scan failed: {e}"),
        }
    }
}