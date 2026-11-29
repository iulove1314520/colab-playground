//! Reverse-proxy friendly HTTP API and browser UI.
//!
//! The core backend is synchronous. Short calls run on Tokio's blocking pool;
//! long operations run as cancellable jobs whose events can be polled by the
//! browser. Bind to localhost and put TLS/authentication in the reverse proxy.

use std::collections::{BTreeSet, HashMap};
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::channel;
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, SystemTime};

use axum::Router;
use axum::body::{self, Body};
use axum::extract::Request;
use axum::extract::{Json, Path, Query, State};
use axum::http::{HeaderMap, StatusCode};
use axum::middleware::{self, Next};
use axum::response::{Html, Response};
use axum::routing::{any, get, post};
use colab_playground_core::accounts::{Account, AccountId, AccountsView, nonce};
use colab_playground_core::backend::{
    AccountUsageView, Backend, BackendKind, Events, GuardReport, InstallMethod, LoginFlow,
    PluginRunEvent, PluginRunSpec, RuntimeRef, RuntimesView, StopOptions, SwitchImpact,
};
use colab_playground_core::host::ProbeReport;
use colab_playground_core::mock::{MockBackend, MockConfig};
use colab_playground_core::paths::write_atomic;
use colab_playground_core::plugins::{PluginInfo, PluginPreview};
use colab_playground_core::provision::ProvisionSpec;
use colab_playground_core::real::{RealBackend, RealConfig};
use colab_playground_core::tunnel::{TunnelEvent, TunnelId, TunnelSpec};
use colab_playground_core::{CancelToken, Defaults, ErrorKind, Toolchain};
use serde::{Deserialize, Serialize};
use sha2::Digest;

#[derive(Clone)]
struct AppState {
    backend: Arc<dyn Backend>,
    jobs: JobStore,
    login: Arc<Mutex<Option<StoredLogin>>>,
    settings_path: Option<PathBuf>,
    auth_token: Option<String>,
    proxy_secret: String,
    background: Arc<Mutex<BackgroundStatus>>,
    plugin_previews: Arc<Mutex<HashMap<String, StoredPluginPreview>>>,
    http: reqwest::Client,
}

type JobStore = Arc<Mutex<HashMap<String, Job>>>;

const MAX_JOB_EVENTS: usize = 1_000;
const JOB_LIST_EVENTS: usize = 30;
const LOGIN_TTL: Duration = Duration::from_secs(10 * 60);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
enum JobStatus {
    Running,
    Succeeded,
    Failed,
    Cancelled,
}

struct Job {
    kind: String,
    status: JobStatus,
    events: Vec<serde_json::Value>,
    result: Option<serde_json::Value>,
    error: Option<String>,
    cancel: CancelToken,
    created_at: SystemTime,
}

#[derive(Serialize)]
struct JobView {
    id: String,
    kind: String,
    status: JobStatus,
    events: Vec<serde_json::Value>,
    events_truncated: bool,
    result: Option<serde_json::Value>,
    error: Option<String>,
    created_at: u64,
}

#[derive(Serialize)]
struct JobStarted {
    id: String,
}

#[derive(Default, Serialize, Deserialize)]
struct WebSettings {
    defaults: Defaults,
}

fn config_dir() -> Option<PathBuf> {
    if let Ok(dir) = std::env::var("COLAB_PLAYGROUND_CONFIG_DIR")
        && !dir.trim().is_empty()
    {
        return Some(PathBuf::from(dir));
    }
    dirs::config_dir().map(|dir| dir.join("colab-playground"))
}

fn settings_path() -> Option<PathBuf> {
    config_dir().map(|dir| dir.join("web-settings.json"))
}

fn load_settings(path: Option<&PathBuf>) -> WebSettings {
    let Some(path) = path else {
        return WebSettings::default();
    };
    let Ok(text) = std::fs::read_to_string(path) else {
        return WebSettings::default();
    };
    serde_json::from_str(&text).unwrap_or_default()
}

fn save_settings(
    path: Option<&PathBuf>,
    settings: &WebSettings,
) -> colab_playground_core::Result<()> {
    let Some(path) = path else {
        return Ok(());
    };
    let text = serde_json::to_string_pretty(settings)?;
    write_atomic(path, text.as_bytes())?;
    Ok(())
}

#[derive(Clone, Default, Serialize)]
struct BackgroundStatus {
    last_run_at: Option<u64>,
    last_error: Option<String>,
    last_report: Option<serde_json::Value>,
}

#[derive(Serialize)]
struct Health {
    ok: bool,
    backend: BackendKind,
    version: &'static str,
}

#[derive(Serialize)]
struct ErrorBody {
    error: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    kind: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    params: Option<std::collections::BTreeMap<String, String>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    next_step: Option<String>,
}

type ApiResult<T> = Result<T, (StatusCode, Json<ErrorBody>)>;

fn error_with(status: StatusCode, error: impl std::fmt::Display) -> (StatusCode, Json<ErrorBody>) {
    (
        status,
        Json(ErrorBody {
            error: error.to_string(),
            kind: None,
            params: None,
            next_step: None,
        }),
    )
}

fn core_error(error: colab_playground_core::Error) -> (StatusCode, Json<ErrorBody>) {
    use ErrorKind as K;
    let status = match error.kind {
        K::InvalidInput | K::ManifestInvalid | K::LoginInvalidCode => StatusCode::BAD_REQUEST,
        K::AccountNotFound | K::PluginNotFound | K::SessionGone => StatusCode::NOT_FOUND,
        K::PluginExists
        | K::AddInProgress
        | K::SessionLimitReached
        | K::PortInUse
        | K::PortReserved
        | K::SshBusy
        | K::Busy
        | K::AccountNotActive
        | K::NoActiveAccount
        | K::ActiveAccountNotAdopted => StatusCode::CONFLICT,
        K::AuthRequired | K::LoginVerificationFailed | K::LegacyTokenPresent => {
            StatusCode::UNAUTHORIZED
        }
        K::RateLimited => StatusCode::TOO_MANY_REQUESTS,
        K::Timeout | K::AllocationTimeout | K::ExecTimeout => StatusCode::GATEWAY_TIMEOUT,
        K::Http | K::GitFailed | K::HealthCheckFailed | K::ConnectionLost => {
            StatusCode::BAD_GATEWAY
        }
        K::Unsupported | K::UnsupportedCliVersion | K::HttpUnavailable => {
            StatusCode::NOT_IMPLEMENTED
        }
        _ => StatusCode::INTERNAL_SERVER_ERROR,
    };
    (
        status,
        Json(ErrorBody {
            error: error.to_string(),
            kind: Some(error.kind.as_str().to_owned()),
            params: Some(error.params),
            next_step: serde_json::to_value(error.next_step)
                .ok()
                .and_then(|value| value.as_str().map(str::to_owned)),
        }),
    )
}

fn api_error(error: impl std::fmt::Display) -> (StatusCode, Json<ErrorBody>) {
    error_with(StatusCode::INTERNAL_SERVER_ERROR, error)
}

fn bad_request(error: impl std::fmt::Display) -> (StatusCode, Json<ErrorBody>) {
    error_with(StatusCode::BAD_REQUEST, error)
}

fn not_found(error: impl std::fmt::Display) -> (StatusCode, Json<ErrorBody>) {
    error_with(StatusCode::NOT_FOUND, error)
}

async fn blocking<T, F>(f: F) -> Result<T, (StatusCode, Json<ErrorBody>)>
where
    T: Send + 'static,
    F: FnOnce() -> colab_playground_core::Result<T> + Send + 'static,
{
    tokio::task::spawn_blocking(f)
        .await
        .map_err(api_error)?
        .map_err(core_error)
}

fn push_job_event(events: &mut Vec<serde_json::Value>, value: serde_json::Value) {
    if events.len() >= MAX_JOB_EVENTS {
        let has_marker = events
            .first()
            .and_then(|event| event.get("event"))
            .and_then(|event| event.as_str())
            == Some("events_skipped");
        if has_marker {
            events.remove(1);
        } else {
            events.remove(0);
            events[0] = serde_json::json!({
                "event": "events_skipped",
                "message": "older events were dropped after the in-memory event limit"
            });
        }
    }
    events.push(value);
}

fn job_view(id: &str, job: &Job, event_limit: Option<usize>) -> JobView {
    let stored_truncated = job
        .events
        .first()
        .is_some_and(|event| event.get("event").and_then(|v| v.as_str()) == Some("events_skipped"));
    let events_truncated =
        stored_truncated || event_limit.is_some_and(|limit| job.events.len() > limit);
    let events = match event_limit {
        Some(limit) if job.events.len() > limit => job.events[job.events.len() - limit..].to_vec(),
        _ => job.events.clone(),
    };
    JobView {
        id: id.to_owned(),
        kind: job.kind.clone(),
        status: job.status,
        events,
        events_truncated,
        result: job.result.clone(),
        error: job.error.clone(),
        created_at: job
            .created_at
            .duration_since(SystemTime::UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs(),
    }
}

fn spawn_job<T, E, F>(jobs: &JobStore, kind: &str, run: F) -> String
where
    T: Serialize + Send + 'static,
    E: Serialize + Send + 'static,
    F: FnOnce(Events<E>, CancelToken) -> colab_playground_core::Result<T> + Send + 'static,
{
    let id = format!("{}-{}", kind, &nonce()[..8]);
    let cancel = CancelToken::new();
    let mut guard = jobs.lock().unwrap_or_else(|e| e.into_inner());
    if guard.len() >= 200 {
        let oldest_finished = guard
            .iter()
            .filter(|(_, job)| !matches!(job.status, JobStatus::Running))
            .min_by_key(|(_, job)| job.created_at)
            .map(|(id, _)| id.clone());
        if let Some(old_id) = oldest_finished {
            guard.remove(&old_id);
        }
    }
    guard.insert(
        id.clone(),
        Job {
            kind: kind.to_owned(),
            status: JobStatus::Running,
            events: Vec::new(),
            result: None,
            error: None,
            cancel: cancel.clone(),
            created_at: SystemTime::now(),
        },
    );
    drop(guard);
    let thread_jobs = jobs.clone();
    let thread_id = id.clone();
    thread::spawn(move || {
        let (events, receiver) = channel::<E>();
        let event_jobs = thread_jobs.clone();
        let event_id = thread_id.clone();
        let event_thread = thread::spawn(move || {
            while let Ok(event) = receiver.recv() {
                let value = serde_json::to_value(event)
                    .unwrap_or_else(|_| serde_json::json!({ "event": "unserializable" }));
                if let Some(job) = event_jobs
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .get_mut(&event_id)
                {
                    push_job_event(&mut job.events, value);
                }
            }
        });
        let result = run(events, cancel);
        let _ = event_thread.join();
        let mut jobs = thread_jobs.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(job) = jobs.get_mut(&thread_id) {
            match result {
                Ok(value) => {
                    job.status = JobStatus::Succeeded;
                    job.result = Some(
                        serde_json::to_value(value)
                            .unwrap_or_else(|_| serde_json::json!({ "result": "unserializable" })),
                    );
                }
                Err(error) => {
                    job.status = if error.is(colab_playground_core::ErrorKind::Cancelled) {
                        JobStatus::Cancelled
                    } else {
                        JobStatus::Failed
                    };
                    job.error = Some(error.to_string());
                }
            }
        }
    });
    id
}

fn parse_account(raw: &str) -> Result<AccountId, (StatusCode, Json<ErrorBody>)> {
    AccountId::new(raw).map_err(bad_request)
}

fn ok() -> Json<serde_json::Value> {
    Json(serde_json::json!({ "ok": true }))
}

fn unix_secs(time: SystemTime) -> u64 {
    time.duration_since(SystemTime::UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs()
}

struct ActiveReset(Arc<AtomicBool>);

impl Drop for ActiveReset {
    fn drop(&mut self) {
        self.0.store(false, Ordering::SeqCst);
    }
}

fn spawn_usage_guard(backend: Arc<dyn Backend>, background: Arc<Mutex<BackgroundStatus>>) {
    let active = Arc::new(AtomicBool::new(false));
    tokio::spawn(async move {
        let mut interval = tokio::time::interval(Duration::from_secs(5));
        loop {
            interval.tick().await;
            if !backend.usage_poll_due()
                || active
                    .compare_exchange(false, true, Ordering::SeqCst, Ordering::SeqCst)
                    .is_err()
            {
                continue;
            }
            let poll_backend = backend.clone();
            let poll_background = background.clone();
            let poll_active = active.clone();
            tokio::task::spawn_blocking(move || {
                let _reset = ActiveReset(poll_active.clone());
                let cancel = CancelToken::new();
                let result: colab_playground_core::Result<GuardReport> = (|| {
                    let report = poll_backend.guard_poll(&cancel)?;
                    let covered: BTreeSet<AccountId> = report
                        .decisions
                        .iter()
                        .map(|decision| decision.session.account.clone())
                        .chain(
                            report
                                .vanished
                                .iter()
                                .map(|runtime| runtime.account.clone()),
                        )
                        .collect();
                    if covered.is_empty() {
                        // No managed session exists, so guard_poll returned before fetching any
                        // usage. The idle-account poll still has to happen.
                        poll_backend.refresh_usage(&[], &cancel)?;
                    } else {
                        let uncovered: Vec<AccountId> = report
                            .usage
                            .iter()
                            .map(|usage| usage.account.clone())
                            .filter(|account| !covered.contains(account))
                            .collect();
                        if !uncovered.is_empty() {
                            poll_backend.refresh_usage(&uncovered, &cancel)?;
                        }
                    }
                    Ok(report)
                })();
                let mut status = poll_background.lock().unwrap_or_else(|e| e.into_inner());
                status.last_run_at = Some(unix_secs(SystemTime::now()));
                match result {
                    Ok(report) => {
                        status.last_error = None;
                        status.last_report = serde_json::to_value(report).ok();
                    }
                    Err(error) => {
                        status.last_error = Some(error.to_string());
                    }
                }
                drop(status);
            });
        }
    });
}

fn proxy_token(secret: &str, id: TunnelId) -> String {
    let digest = sha2::Sha256::digest(format!("{secret}:proxy:{}", id.0));
    digest[..16]
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect()
}

fn valid_proxy_capability(path: &str, secret: &str) -> bool {
    let mut parts = path.strip_prefix("/proxy/").unwrap_or_default().split('/');
    let (Some(token), Some(id)) = (parts.next(), parts.next()) else {
        return false;
    };
    let Ok(id) = id.parse::<u64>().map(TunnelId) else {
        return false;
    };
    token_eq(token, &proxy_token(secret, id))
}

fn token_eq(left: &str, right: &str) -> bool {
    let left = left.as_bytes();
    let right = right.as_bytes();
    left.len() == right.len()
        && left
            .iter()
            .zip(right)
            .fold(0u8, |diff, (a, b)| diff | (a ^ b))
            == 0
}

async fn require_token(
    State(state): State<AppState>,
    headers: HeaderMap,
    request: Request,
    next: Next,
) -> Result<axum::response::Response, StatusCode> {
    let Some(expected) = &state.auth_token else {
        return Ok(next.run(request).await);
    };
    if request.uri().path() == "/"
        || valid_proxy_capability(request.uri().path(), &state.proxy_secret)
    {
        return Ok(next.run(request).await);
    }
    let authorized = headers
        .get(axum::http::header::AUTHORIZATION)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.strip_prefix("Bearer "))
        .is_some_and(|token| token_eq(token, expected));
    if authorized {
        Ok(next.run(request).await)
    } else {
        Err(StatusCode::UNAUTHORIZED)
    }
}

async fn health(State(state): State<AppState>) -> Json<Health> {
    Json(Health {
        ok: true,
        backend: state.backend.kind(),
        version: env!("CARGO_PKG_VERSION"),
    })
}

// ---- environment and defaults

async fn probe(State(state): State<AppState>) -> ApiResult<Json<ProbeReport>> {
    blocking(move || state.backend.probe(&CancelToken::new()))
        .await
        .map(Json)
}

async fn install_cli(
    State(state): State<AppState>,
    Json(method): Json<InstallMethod>,
) -> ApiResult<Json<JobStarted>> {
    let id = spawn_job(&state.jobs, "install-cli", move |events, cancel| {
        state.backend.install_cli(method, events, &cancel)
    });
    Ok(Json(JobStarted { id }))
}

async fn get_defaults(State(state): State<AppState>) -> Json<Defaults> {
    Json(state.backend.defaults())
}

async fn set_defaults(
    State(state): State<AppState>,
    Json(defaults): Json<Defaults>,
) -> ApiResult<Json<Defaults>> {
    blocking(move || {
        save_settings(
            state.settings_path.as_ref(),
            &WebSettings {
                defaults: defaults.clone(),
            },
        )?;
        state.backend.set_defaults(defaults.clone());
        Ok(defaults)
    })
    .await
    .map(Json)
}

// ---- accounts

async fn accounts(State(state): State<AppState>) -> ApiResult<Json<AccountsView>> {
    blocking(move || state.backend.accounts(&CancelToken::new()))
        .await
        .map(Json)
}

async fn adopt_account(State(state): State<AppState>) -> ApiResult<Json<Account>> {
    blocking(move || state.backend.adopt_active_account(&CancelToken::new()))
        .await
        .map(Json)
}

#[derive(Serialize)]
struct LoginStarted {
    auth_url: String,
}

async fn begin_login(State(state): State<AppState>) -> ApiResult<Json<LoginStarted>> {
    let stale = {
        let mut current = state.login.lock().unwrap_or_else(|e| e.into_inner());
        match current.as_ref() {
            Some(stored) if stored.started_at.elapsed().unwrap_or_default() >= LOGIN_TTL => {
                current.take()
            }
            Some(_) => {
                return Err(core_error(colab_playground_core::Error::new(
                    ErrorKind::AddInProgress,
                )));
            }
            None => None,
        }
    };
    if let Some(stored) = stale {
        let _ = blocking(move || stored.flow.cancel()).await;
    }
    let login = state.login.clone();
    let flow = blocking(move || state.backend.begin_add_account(&CancelToken::new())).await?;
    let auth_url = flow.auth_url().to_owned();
    *login.lock().unwrap_or_else(|e| e.into_inner()) = Some(StoredLogin {
        started_at: SystemTime::now(),
        flow,
    });
    Ok(Json(LoginStarted { auth_url }))
}

#[derive(Deserialize)]
struct LoginCode {
    code: String,
}

async fn submit_login(
    State(state): State<AppState>,
    Json(body): Json<LoginCode>,
) -> ApiResult<Json<serde_json::Value>> {
    let stored = state
        .login
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .take()
        .ok_or_else(|| bad_request("no login is in progress"))?;
    if stored.started_at.elapsed().unwrap_or_default() >= LOGIN_TTL {
        let _ = blocking(move || stored.flow.cancel()).await;
        return Err(bad_request("login expired; start again"));
    }
    blocking(move || stored.flow.submit_code(&body.code, &CancelToken::new()))
        .await
        .map(|account| Json(serde_json::to_value(account).unwrap_or_default()))
}

async fn cancel_login(State(state): State<AppState>) -> ApiResult<Json<serde_json::Value>> {
    let stored = state
        .login
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .take()
        .ok_or_else(|| bad_request("no login is in progress"))?;
    blocking(move || stored.flow.cancel()).await?;
    Ok(ok())
}

async fn switch_impact(
    State(state): State<AppState>,
    Path(account): Path<String>,
) -> ApiResult<Json<SwitchImpact>> {
    let account = parse_account(&account)?;
    blocking(move || state.backend.switch_impact(&account))
        .await
        .map(Json)
}

async fn switch_account(
    State(state): State<AppState>,
    Json(account): Json<AccountId>,
) -> ApiResult<Json<AccountsView>> {
    blocking(move || state.backend.switch_account(&account, &CancelToken::new()))
        .await
        .map(Json)
}

async fn remove_account(
    State(state): State<AppState>,
    Json(account): Json<AccountId>,
) -> ApiResult<Json<serde_json::Value>> {
    blocking(move || state.backend.remove_account(&account, &CancelToken::new())).await?;
    Ok(ok())
}

// ---- usage, runtimes and guard

async fn usage(State(state): State<AppState>) -> ApiResult<Json<Vec<AccountUsageView>>> {
    blocking(move || Ok(state.backend.usage())).await.map(Json)
}

async fn refresh_usage(State(state): State<AppState>) -> ApiResult<Json<Vec<AccountUsageView>>> {
    blocking(move || state.backend.refresh_usage(&[], &CancelToken::new()))
        .await
        .map(Json)
}

async fn runtimes(State(state): State<AppState>) -> ApiResult<Json<RuntimesView>> {
    blocking(move || state.backend.runtimes(&CancelToken::new()))
        .await
        .map(Json)
}

async fn provision_runtime(
    State(state): State<AppState>,
    Json(spec): Json<ProvisionSpec>,
) -> ApiResult<Json<JobStarted>> {
    spec.validate().map_err(bad_request)?;
    let id = spawn_job(&state.jobs, "provision", move |events, cancel| {
        state.backend.provision(spec, events, &cancel)
    });
    Ok(Json(JobStarted { id }))
}

async fn stop_runtime(
    State(state): State<AppState>,
    Json(target): Json<RuntimeRef>,
) -> ApiResult<Json<serde_json::Value>> {
    blocking(move || {
        state
            .backend
            .stop_session(&target, StopOptions::default(), &CancelToken::new())
    })
    .await?;
    Ok(ok())
}

#[derive(Deserialize)]
struct ExtendRequest {
    target: RuntimeRef,
    seconds: u64,
}

async fn extend_runtime(
    State(state): State<AppState>,
    Json(body): Json<ExtendRequest>,
) -> ApiResult<Json<serde_json::Value>> {
    blocking(move || {
        state.backend.extend_session(
            &body.target,
            Duration::from_secs(body.seconds),
            &CancelToken::new(),
        )
    })
    .await
    .map(|extension| Json(serde_json::json!({ "runtime_secs": extension.runtime.as_secs() })))
}

async fn set_auto_stop(
    State(state): State<AppState>,
    Json(body): Json<ExtendRequest>,
) -> ApiResult<Json<serde_json::Value>> {
    blocking(move || {
        state.backend.set_auto_stop(
            &body.target,
            Duration::from_secs(body.seconds),
            &CancelToken::new(),
        )
    })
    .await?;
    Ok(ok())
}

async fn cancel_auto_stop(
    State(state): State<AppState>,
    Json(target): Json<RuntimeRef>,
) -> ApiResult<Json<serde_json::Value>> {
    blocking(move || state.backend.cancel_auto_stop(&target, &CancelToken::new())).await?;
    Ok(ok())
}

async fn guard_poll(State(state): State<AppState>) -> ApiResult<Json<serde_json::Value>> {
    let report = blocking(move || state.backend.guard_poll(&CancelToken::new())).await?;
    Ok(Json(serde_json::to_value(report).map_err(api_error)?))
}

// ---- tunnels

async fn tunnels(State(state): State<AppState>) -> ApiResult<Json<Vec<serde_json::Value>>> {
    let secret = state.proxy_secret.clone();
    let tunnels = blocking(move || Ok(state.backend.tunnels())).await?;
    Ok(Json(
        tunnels
            .into_iter()
            .map(|tunnel| {
                let mut value = serde_json::to_value(&tunnel).unwrap_or_default();
                if let Some(object) = value.as_object_mut() {
                    object.insert(
                        "proxy_token".to_owned(),
                        serde_json::Value::String(proxy_token(&secret, tunnel.id)),
                    );
                }
                value
            })
            .collect(),
    ))
}

async fn open_tunnel(
    State(state): State<AppState>,
    Json(spec): Json<TunnelSpec>,
) -> ApiResult<Json<TunnelId>> {
    spec.validate().map_err(bad_request)?;
    blocking(move || {
        let (events, receiver) = channel();
        thread::spawn(move || while receiver.recv().is_ok() {});
        state.backend.open_tunnel(spec, events)
    })
    .await
    .map(Json)
}

async fn close_tunnel(
    State(state): State<AppState>,
    Json(id): Json<TunnelId>,
) -> ApiResult<Json<serde_json::Value>> {
    blocking(move || state.backend.close_tunnel(id)).await?;
    Ok(ok())
}

// ---- plugins, secrets and Hugging Face

async fn plugins(State(state): State<AppState>) -> ApiResult<Json<Vec<PluginInfo>>> {
    blocking(move || Ok(state.backend.plugins()))
        .await
        .map(Json)
}

async fn plugin_template(
    State(state): State<AppState>,
    Path(id): Path<String>,
) -> ApiResult<Json<PluginRunSpec>> {
    blocking(move || state.backend.plugin_run_template(&id))
        .await
        .map(Json)
}

async fn run_plugin(
    State(state): State<AppState>,
    Json(spec): Json<PluginRunSpec>,
) -> ApiResult<Json<JobStarted>> {
    let id = spawn_job(&state.jobs, "plugin-run", move |events, cancel| {
        let outcome = state.backend.run_plugin(spec, events.clone(), &cancel)?;
        let (tunnel_events, _tunnel_receiver) = channel::<TunnelEvent>();
        for endpoint in &outcome.endpoints {
            let result = state.backend.open_tunnel(
                TunnelSpec {
                    account: outcome.account.clone(),
                    session: outcome.session.clone(),
                    local_port: endpoint.remote_port,
                    remote_port: endpoint.remote_port,
                    health_path: endpoint.health.clone(),
                },
                tunnel_events.clone(),
            );
            let line = match result {
                Ok(tunnel) => format!(
                    "endpoint {} is forwarded as 127.0.0.1:{} (tunnel {})",
                    endpoint.id, endpoint.remote_port, tunnel.0
                ),
                Err(error) => format!(
                    "endpoint {} could not be forwarded automatically: {error}",
                    endpoint.id
                ),
            };
            let _ = events.send(PluginRunEvent::Log { lines: vec![line] });
        }
        Ok(outcome)
    });
    Ok(Json(JobStarted { id }))
}

#[derive(Deserialize)]
struct PluginEnabled {
    id: String,
    enabled: bool,
}

async fn set_plugin_enabled(
    State(state): State<AppState>,
    Json(body): Json<PluginEnabled>,
) -> ApiResult<Json<serde_json::Value>> {
    blocking(move || state.backend.set_plugin_enabled(&body.id, body.enabled)).await?;
    Ok(ok())
}

async fn remove_plugin(
    State(state): State<AppState>,
    Json(id): Json<String>,
) -> ApiResult<Json<serde_json::Value>> {
    blocking(move || state.backend.remove_plugin(&id)).await?;
    Ok(ok())
}

#[derive(Deserialize)]
struct PluginInstall {
    location: String,
}

#[derive(Deserialize)]
struct SecretRequest {
    name: String,
    value: Option<String>,
}

async fn set_secret(
    State(state): State<AppState>,
    Json(body): Json<SecretRequest>,
) -> ApiResult<Json<serde_json::Value>> {
    let value = body
        .value
        .ok_or_else(|| bad_request("secret value is required"))?;
    blocking(move || {
        state
            .backend
            .set_secret(&body.name, &value, &CancelToken::new())
    })
    .await?;
    Ok(ok())
}

async fn has_secret(
    State(state): State<AppState>,
    Path(name): Path<String>,
) -> ApiResult<Json<bool>> {
    blocking(move || state.backend.has_secret(&name, &CancelToken::new()))
        .await
        .map(Json)
}

async fn delete_secret(
    State(state): State<AppState>,
    Json(name): Json<String>,
) -> ApiResult<Json<serde_json::Value>> {
    blocking(move || state.backend.delete_secret(&name, &CancelToken::new())).await?;
    Ok(ok())
}

#[derive(Deserialize)]
struct HfSearch {
    q: String,
    limit: Option<u32>,
}

async fn hf_search(
    State(state): State<AppState>,
    Query(query): Query<HfSearch>,
) -> ApiResult<Json<serde_json::Value>> {
    let result = blocking(move || {
        state
            .backend
            .hf_search(&query.q, query.limit.unwrap_or(10), &CancelToken::new())
    })
    .await?;
    Ok(Json(serde_json::to_value(result).map_err(api_error)?))
}

#[derive(Deserialize)]
struct HfFiles {
    repo: String,
}

async fn hf_files(
    State(state): State<AppState>,
    Query(query): Query<HfFiles>,
) -> ApiResult<Json<serde_json::Value>> {
    let result = blocking(move || state.backend.hf_files(&query.repo, &CancelToken::new())).await?;
    Ok(Json(serde_json::to_value(result).map_err(api_error)?))
}

async fn background_status(State(state): State<AppState>) -> Json<BackgroundStatus> {
    Json(
        state
            .background
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone(),
    )
}

async fn measured_rates(State(state): State<AppState>) -> ApiResult<Json<serde_json::Value>> {
    let rates = blocking(move || Ok(state.backend.measured_rates())).await?;
    Ok(Json(serde_json::to_value(rates).map_err(api_error)?))
}

async fn provision_template(State(state): State<AppState>) -> Json<ProvisionSpec> {
    let defaults = state.backend.defaults();
    let name = state.backend.new_session_name(None);
    Json(defaults.provision_spec(name))
}

struct StoredPluginPreview {
    created_at: SystemTime,
    preview: PluginPreview,
}

struct StoredLogin {
    started_at: SystemTime,
    flow: Box<dyn LoginFlow>,
}

#[derive(Serialize)]
struct PreviewStarted {
    id: String,
    preview: serde_json::Value,
}

fn preview_view(preview: &PluginPreview) -> serde_json::Value {
    let mut value = serde_json::to_value(preview).unwrap_or_default();
    if let Some(object) = value.as_object_mut() {
        object.remove("staged_dir");
    }
    value
}

fn cleanup_previews(state: &AppState) {
    let cutoff = SystemTime::now() - Duration::from_secs(15 * 60);
    let expired: Vec<PluginPreview> = {
        let mut previews = state
            .plugin_previews
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let ids: Vec<String> = previews
            .iter()
            .filter(|(_, stored)| stored.created_at < cutoff)
            .map(|(id, _)| id.clone())
            .collect();
        ids.into_iter()
            .filter_map(|id| previews.remove(&id).map(|stored| stored.preview))
            .collect()
    };
    for preview in expired {
        state.backend.discard_plugin_preview(&preview);
    }
}

fn spawn_preview_cleanup(state: AppState) {
    tokio::spawn(async move {
        let mut interval = tokio::time::interval(Duration::from_secs(60));
        loop {
            interval.tick().await;
            cleanup_previews(&state);
        }
    });
}

fn store_preview(state: &AppState, preview: PluginPreview) -> PreviewStarted {
    cleanup_previews(state);
    let mut previews = state
        .plugin_previews
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    let id = loop {
        let candidate = format!("preview-{}", &nonce()[..8]);
        if !previews.contains_key(&candidate) {
            break candidate;
        }
    };
    previews.insert(
        id.clone(),
        StoredPluginPreview {
            created_at: SystemTime::now(),
            preview: preview.clone(),
        },
    );
    drop(previews);
    PreviewStarted {
        id,
        preview: preview_view(&preview),
    }
}

async fn preview_plugin_git(
    State(state): State<AppState>,
    Json(body): Json<PluginInstall>,
) -> ApiResult<Json<PreviewStarted>> {
    let backend = state.backend.clone();
    let preview =
        blocking(move || backend.inspect_plugin_git(&body.location, &CancelToken::new())).await?;
    Ok(Json(store_preview(&state, preview)))
}

async fn preview_plugin_folder(
    State(state): State<AppState>,
    Json(body): Json<PluginInstall>,
) -> ApiResult<Json<PreviewStarted>> {
    let backend = state.backend.clone();
    let preview =
        blocking(move || backend.inspect_plugin_folder(std::path::Path::new(&body.location)))
            .await?;
    Ok(Json(store_preview(&state, preview)))
}

async fn install_preview(
    State(state): State<AppState>,
    Json(id): Json<String>,
) -> ApiResult<Json<PluginInfo>> {
    let preview = state
        .plugin_previews
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .remove(&id)
        .ok_or_else(|| not_found("plugin preview not found"))?
        .preview;
    blocking(move || state.backend.install_plugin(&preview))
        .await
        .map(Json)
}

async fn discard_preview(
    State(state): State<AppState>,
    Json(id): Json<String>,
) -> ApiResult<Json<serde_json::Value>> {
    let preview = state
        .plugin_previews
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .remove(&id)
        .ok_or_else(|| not_found("plugin preview not found"))?
        .preview;
    blocking(move || {
        state.backend.discard_plugin_preview(&preview);
        Ok(())
    })
    .await?;
    Ok(ok())
}

const ENDPOINT_AUTHORIZATION: &str = "x-colab-endpoint-authorization";

fn header_allowed(name: &axum::http::HeaderName) -> bool {
    !matches!(
        name.as_str(),
        "connection"
            | "host"
            | "content-length"
            | "transfer-encoding"
            | "keep-alive"
            | "proxy-authorization"
            | "te"
            | "trailer"
            | "upgrade"
            | "authorization"
            | "cookie"
            | ENDPOINT_AUTHORIZATION
    )
}

fn rewritten_location(location: &str, local_port: u16) -> Option<String> {
    let root_relative = if location.starts_with('/') && !location.starts_with("//") {
        Some(location.to_owned())
    } else {
        [
            format!("http://127.0.0.1:{local_port}"),
            format!("http://localhost:{local_port}"),
            format!("http://[::1]:{local_port}"),
        ]
        .iter()
        .find_map(|prefix| {
            location.strip_prefix(prefix).and_then(|rest| {
                (rest.is_empty() || rest.starts_with(['/', '?', '#'])).then(|| rest.to_owned())
            })
        })
    }?;
    if root_relative.is_empty() {
        Some("./".to_owned())
    } else {
        Some(format!(".{root_relative}"))
    }
}

async fn proxy_tunnel_request(
    state: AppState,
    id: TunnelId,
    token: &str,
    path: &str,
    request: Request,
) -> Result<Response, StatusCode> {
    let tunnel = blocking(move || Ok(state.backend.tunnels()))
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?
        .into_iter()
        .find(|tunnel| tunnel.id == id && !tunnel.state.is_terminal())
        .ok_or(StatusCode::NOT_FOUND)?;
    let raw_prefix = format!("/proxy/{}/{}", token, id.0);
    let raw_path = request
        .uri()
        .path()
        .strip_prefix(&raw_prefix)
        .unwrap_or(path)
        .trim_start_matches('/');
    let query = request
        .uri()
        .query()
        .map(|query| format!("?{query}"))
        .unwrap_or_default();
    let url = format!(
        "http://127.0.0.1:{}/{}{}",
        tunnel.spec.local_port, raw_path, query
    );
    let method = request.method().clone();
    let headers = request.headers().clone();
    let bytes = body::to_bytes(request.into_body(), 100 * 1024 * 1024)
        .await
        .map_err(|_| StatusCode::PAYLOAD_TOO_LARGE)?;
    let mut upstream = state.http.request(method, url).body(bytes);
    for (name, value) in &headers {
        if name.as_str() == ENDPOINT_AUTHORIZATION {
            upstream = upstream.header(axum::http::header::AUTHORIZATION, value);
        } else if header_allowed(name) {
            upstream = upstream.header(name, value);
        }
    }
    let response = upstream.send().await.map_err(|_| StatusCode::BAD_GATEWAY)?;
    let mut builder = Response::builder().status(response.status());
    for (name, value) in response.headers() {
        if !header_allowed(name) {
            continue;
        }
        if name == axum::http::header::LOCATION
            && let Ok(location) = value.to_str()
            && let Some(rewritten) = rewritten_location(location, tunnel.spec.local_port)
            && let Ok(rewritten) = axum::http::HeaderValue::from_str(&rewritten)
        {
            builder = builder.header(name, rewritten);
            continue;
        }
        builder = builder.header(name, value);
    }
    builder
        .body(Body::from_stream(response.bytes_stream()))
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)
}

async fn proxy_tunnel_root(
    State(state): State<AppState>,
    Path((_token, id)): Path<(String, TunnelId)>,
    request: Request,
) -> Result<Response, StatusCode> {
    proxy_tunnel_request(state, id, &_token, "", request).await
}

async fn proxy_tunnel_path(
    State(state): State<AppState>,
    Path((_token, id, path)): Path<(String, TunnelId, String)>,
    request: Request,
) -> Result<Response, StatusCode> {
    proxy_tunnel_request(state, id, &_token, &path, request).await
}

// ---- jobs and update check

async fn jobs(State(state): State<AppState>) -> Json<Vec<JobView>> {
    let jobs = state.jobs.lock().unwrap_or_else(|e| e.into_inner());
    Json(
        jobs.iter()
            .map(|(id, job)| job_view(id, job, Some(JOB_LIST_EVENTS)))
            .collect(),
    )
}

async fn job(State(state): State<AppState>, Path(id): Path<String>) -> ApiResult<Json<JobView>> {
    let jobs = state.jobs.lock().unwrap_or_else(|e| e.into_inner());
    let job = jobs.get(&id).ok_or_else(|| not_found("job not found"))?;
    Ok(Json(job_view(&id, job, None)))
}

async fn cancel_job(
    State(state): State<AppState>,
    Path(id): Path<String>,
) -> ApiResult<Json<serde_json::Value>> {
    let jobs = state.jobs.lock().unwrap_or_else(|e| e.into_inner());
    let job = jobs.get(&id).ok_or_else(|| not_found("job not found"))?;
    job.cancel.cancel();
    Ok(ok())
}

async fn check_update(State(state): State<AppState>) -> ApiResult<Json<serde_json::Value>> {
    let result = blocking(move || state.backend.check_for_update(&CancelToken::new())).await?;
    Ok(Json(serde_json::to_value(result).map_err(api_error)?))
}

const INDEX: &str = include_str!("../static/index.html");

async fn index() -> impl axum::response::IntoResponse {
    (
        [
            (axum::http::header::CACHE_CONTROL, "no-cache"),
            (axum::http::header::X_CONTENT_TYPE_OPTIONS, "nosniff"),
            (axum::http::header::X_FRAME_OPTIONS, "DENY"),
            (axum::http::header::REFERRER_POLICY, "no-referrer"),
            (
                axum::http::header::CONTENT_SECURITY_POLICY,
                "default-src 'self'; script-src 'self' 'unsafe-inline'; style-src 'self' 'unsafe-inline'; connect-src 'self'; img-src 'self' data:; object-src 'none'; base-uri 'none'",
            ),
        ],
        Html(INDEX),
    )
}

#[derive(Default)]
struct HostOptions {
    wsl_distro: Option<String>,
    colab_path: Option<String>,
    colab_python: Option<String>,
}

fn backend_from_args(
    mock: bool,
    defaults: Defaults,
    host_options: &HostOptions,
) -> colab_playground_core::Result<Arc<dyn Backend>> {
    if mock {
        let mut config = MockConfig::interactive(Duration::from_millis(100));
        config.defaults = defaults;
        Ok(Arc::new(MockBackend::new(config)))
    } else {
        let mut config = RealConfig::for_app(defaults)?;
        if let colab_playground_core::Host::Wsl { distro } = &mut config.host {
            distro.clone_from(&host_options.wsl_distro);
        }
        config.toolchain = match (&host_options.colab_path, &host_options.colab_python) {
            (Some(colab), Some(python)) => Some(Toolchain {
                colab: colab.clone(),
                helper_python: python.clone(),
            }),
            (Some(colab), None) => Some(Toolchain::from_colab_path(colab.clone())),
            (None, _) => None,
        };
        Ok(Arc::new(RealBackend::new(config)?))
    }
}

fn build_app(state: AppState) -> Router {
    Router::new()
        .route("/", get(index))
        .route("/api/health", get(health))
        .route("/api/environment/probe", get(probe))
        .route("/api/environment/install-cli", post(install_cli))
        .route(
            "/api/defaults",
            get(get_defaults).put(set_defaults).post(set_defaults),
        )
        .route("/api/accounts", get(accounts))
        .route("/api/accounts/adopt", post(adopt_account))
        .route("/api/accounts/login/begin", post(begin_login))
        .route("/api/accounts/login/submit", post(submit_login))
        .route("/api/accounts/login/cancel", post(cancel_login))
        .route("/api/accounts/switch", post(switch_account))
        .route("/api/accounts/switch-impact/{account}", get(switch_impact))
        .route("/api/accounts/remove", post(remove_account))
        .route("/api/usage", get(usage))
        .route("/api/usage/refresh", post(refresh_usage))
        .route("/api/runtimes", get(runtimes))
        .route("/api/runtimes/template", get(provision_template))
        .route("/api/runtimes/measured-rates", get(measured_rates))
        .route("/api/runtimes/provision", post(provision_runtime))
        .route("/api/runtimes/stop", post(stop_runtime))
        .route("/api/runtimes/extend", post(extend_runtime))
        .route("/api/runtimes/auto-stop", post(set_auto_stop))
        .route("/api/runtimes/auto-stop/cancel", post(cancel_auto_stop))
        .route("/api/guard/poll", post(guard_poll))
        .route("/api/background", get(background_status))
        .route("/api/tunnels", get(tunnels))
        .route("/api/tunnels/open", post(open_tunnel))
        .route("/api/tunnels/close", post(close_tunnel))
        .route("/proxy/{token}/{id}", any(proxy_tunnel_root))
        .route("/proxy/{token}/{id}/{*path}", any(proxy_tunnel_path))
        .route("/api/plugins", get(plugins))
        .route("/api/plugins/template/{id}", get(plugin_template))
        .route("/api/plugins/run", post(run_plugin))
        .route("/api/plugins/enabled", post(set_plugin_enabled))
        .route("/api/plugins/remove", post(remove_plugin))
        .route("/api/plugins/preview/git", post(preview_plugin_git))
        .route("/api/plugins/preview/folder", post(preview_plugin_folder))
        .route("/api/plugins/install", post(install_preview))
        .route("/api/plugins/preview/discard", post(discard_preview))
        .route("/api/secrets", post(set_secret))
        .route("/api/secrets/has/{name}", get(has_secret))
        .route("/api/secrets/delete", post(delete_secret))
        .route("/api/hf/search", get(hf_search))
        .route("/api/hf/files", get(hf_files))
        .route("/api/jobs", get(jobs))
        .route("/api/jobs/{id}", get(job))
        .route("/api/jobs/{id}/cancel", post(cancel_job))
        .route("/api/update/check", post(check_update))
        .layer(middleware::from_fn_with_state(state.clone(), require_token))
        .with_state(state)
}

#[tokio::main]
async fn main() {
    let mut listen = "127.0.0.1:8080".to_owned();
    let mut mock = std::env::var("COLAB_PLAYGROUND_BACKEND").is_ok_and(|v| v == "mock");
    if cfg!(debug_assertions) && std::env::var("COLAB_PLAYGROUND_BACKEND").is_err() {
        mock = true;
    }
    let settings_file = settings_path();
    let settings = load_settings(settings_file.as_ref());
    let mut host_options = HostOptions::default();
    let mut auth_token = std::env::var("COLAB_PLAYGROUND_WEB_TOKEN").ok();
    let mut args = std::env::args().skip(1);
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--mock" => mock = true,
            "--real" => mock = false,
            "--listen" => {
                listen = args.next().unwrap_or_else(|| {
                    eprintln!("--listen needs a value");
                    std::process::exit(2);
                });
            }
            "--auth-token" => {
                auth_token = Some(args.next().unwrap_or_else(|| {
                    eprintln!("--auth-token needs a value");
                    std::process::exit(2);
                }));
            }
            "--wsl-distro" => {
                host_options.wsl_distro = Some(args.next().unwrap_or_else(|| {
                    eprintln!("--wsl-distro needs a value");
                    std::process::exit(2);
                }));
            }
            "--colab-path" => {
                host_options.colab_path = Some(args.next().unwrap_or_else(|| {
                    eprintln!("--colab-path needs a value");
                    std::process::exit(2);
                }));
            }
            "--colab-python" => {
                host_options.colab_python = Some(args.next().unwrap_or_else(|| {
                    eprintln!("--colab-python needs a value");
                    std::process::exit(2);
                }));
            }
            _ if arg.starts_with("--listen=") => {
                listen = arg.trim_start_matches("--listen=").to_owned();
            }
            "--help" | "-h" => {
                println!(
                    "Usage: colab-playground-web [--mock|--real] [--listen HOST:PORT] [--auth-token TOKEN] [--wsl-distro NAME] [--colab-path PATH] [--colab-python PATH]"
                );
                return;
            }
            _ => {
                eprintln!("unknown argument {arg:?}");
                std::process::exit(2);
            }
        }
    }
    let backend =
        backend_from_args(mock, settings.defaults.clone(), &host_options).unwrap_or_else(|error| {
            eprintln!("failed to initialise backend: {error}");
            std::process::exit(1);
        });
    let background = Arc::new(Mutex::new(BackgroundStatus::default()));
    spawn_usage_guard(backend.clone(), background.clone());
    let auth_configured = auth_token.is_some();
    let app_state = AppState {
        backend,
        jobs: Arc::new(Mutex::new(HashMap::new())),
        login: Arc::new(Mutex::new(None)),
        settings_path: settings_file,
        auth_token,
        proxy_secret: format!("{}{}", nonce(), nonce()),
        background,
        plugin_previews: Arc::new(Mutex::new(HashMap::new())),
        http: reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .build()
            .unwrap_or_else(|error| {
                eprintln!("failed to initialise HTTP client: {error}");
                std::process::exit(1);
            }),
    };
    spawn_preview_cleanup(app_state.clone());
    let app = build_app(app_state);
    let address: SocketAddr = listen.parse().unwrap_or_else(|error| {
        eprintln!("invalid listen address {listen:?}: {error}");
        std::process::exit(2);
    });
    if !auth_configured && !address.ip().is_loopback() {
        eprintln!(
            "warning: {address} is reachable from other machines and no bearer token is configured; keep it behind an authenticated reverse proxy"
        );
    }
    let listener = tokio::net::TcpListener::bind(address)
        .await
        .unwrap_or_else(|error| {
            eprintln!("cannot listen on {address}: {error}");
            std::process::exit(1);
        });
    println!("listening on http://{address}");
    axum::serve(listener, app).await.unwrap_or_else(|error| {
        eprintln!("server stopped: {error}");
        std::process::exit(1);
    });
}

#[cfg(test)]
mod tests {
    use super::*;
    use colab_playground_core::guard::GuardPolicy;

    #[test]
    fn provision_spec_deserializes_seconds() {
        let spec: ProvisionSpec = serde_json::from_str(
            r#"{
                "name":"test-1","accelerator":"T4","high_mem":false,
                "min_vram_mib":null,"max_attempts":3,"retry_delay":20,
                "on_exhausted":"stop_and_fail",
                "guard":{"max_runtime":7200,"max_spend_cu":null,"min_balance_cu":null,"idle_timeout":null}
            }"#,
        )
        .unwrap();
        assert_eq!(spec.retry_delay, Duration::from_secs(20));
        assert_eq!(spec.guard.max_runtime, Some(Duration::from_secs(7200)));
    }

    #[test]
    fn runtime_ref_deserializes() {
        let target: RuntimeRef =
            serde_json::from_str(r#"{"account":"mock1","endpoint":"endpoint","name":"session"}"#)
                .unwrap();
        assert_eq!(target.account.as_str(), "mock1");
    }

    #[test]
    fn default_policy_shape_is_stable() {
        let policy: GuardPolicy = serde_json::from_str("{}").unwrap();
        assert_eq!(policy, GuardPolicy::unlimited());
    }

    #[test]
    fn core_errors_keep_kind_and_use_client_visible_status() {
        let (status, body) = core_error(colab_playground_core::Error::invalid("account", "bad"));
        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert_eq!(body.0.kind.as_deref(), Some("invalid_input"));
    }

    #[test]
    fn proxy_does_not_forward_management_credentials() {
        assert!(!header_allowed(&axum::http::HeaderName::from_static(
            "authorization"
        )));
        assert!(!header_allowed(&axum::http::HeaderName::from_static(
            "cookie"
        )));
        assert!(!header_allowed(&axum::http::HeaderName::from_static(
            ENDPOINT_AUTHORIZATION
        )));
        assert!(header_allowed(&axum::http::HeaderName::from_static(
            "content-type"
        )));
    }

    #[test]
    fn bearer_comparison_does_not_short_circuit_on_content() {
        assert!(token_eq("same-token", "same-token"));
        assert!(!token_eq("same-token", "samf-token"));
        assert!(!token_eq("same-token", "same-token-longer"));
    }

    #[test]
    fn proxy_capability_is_tunnel_scoped() {
        let secret = "server-secret";
        let token = proxy_token(secret, TunnelId(7));
        assert!(valid_proxy_capability(
            &format!("/proxy/{token}/7/v1/models"),
            secret
        ));
        assert!(!valid_proxy_capability(
            &format!("/proxy/{token}/8/v1/models"),
            secret
        ));
        assert!(!valid_proxy_capability("/proxy/bad/7/v1/models", secret));
    }

    #[test]
    fn job_event_cap_keeps_a_marker_and_recent_events() {
        let mut events = Vec::new();
        for n in 0..(MAX_JOB_EVENTS + 3) {
            push_job_event(&mut events, serde_json::json!({ "event": "log", "n": n }));
        }
        assert_eq!(events.len(), MAX_JOB_EVENTS);
        assert_eq!(
            events[0].get("event").and_then(|v| v.as_str()),
            Some("events_skipped")
        );
        assert_eq!(
            events
                .last()
                .and_then(|v| v.get("n"))
                .and_then(|v| v.as_u64()),
            Some((MAX_JOB_EVENTS + 2) as u64)
        );
    }
    #[test]
    fn proxy_root_redirects_stay_inside_the_tunnel_prefix() {
        assert_eq!(rewritten_location("/v1", 7860).as_deref(), Some("./v1"));
        assert_eq!(
            rewritten_location("http://127.0.0.1:7860/auth?next=/", 7860).as_deref(),
            Some("./auth?next=/")
        );
        assert_eq!(rewritten_location("https://example.com/x", 7860), None);
        assert_eq!(rewritten_location("//example.com/x", 7860), None);
        assert_eq!(
            rewritten_location("http://127.0.0.1:7860@example.com/x", 7860),
            None
        );
    }
}
