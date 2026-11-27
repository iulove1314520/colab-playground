//! Reverse-proxy friendly HTTP API and browser UI.
//!
//! The core backend is synchronous. Short calls run on Tokio's blocking pool;
//! long operations run as cancellable jobs whose events can be polled by the
//! browser. Bind to localhost and put TLS/authentication in the reverse proxy.

use std::collections::HashMap;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::mpsc::channel;
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, SystemTime};

use axum::Router;
use axum::extract::Request;
use axum::extract::{Json, Path, Query, State};
use axum::http::{HeaderMap, StatusCode};
use axum::middleware::{self, Next};
use axum::response::Html;
use axum::routing::{get, post};
use colab_playground_core::accounts::{AccountId, AccountsView, nonce};
use colab_playground_core::backend::{
    AccountUsageView, Backend, BackendKind, Events, InstallMethod, LoginFlow, PluginRunSpec,
    RuntimeRef, RuntimesView, StopOptions, SwitchImpact,
};
use colab_playground_core::host::ProbeReport;
use colab_playground_core::mock::{MockBackend, MockConfig};
use colab_playground_core::paths::write_atomic;
use colab_playground_core::plugins::PluginInfo;
use colab_playground_core::provision::ProvisionSpec;
use colab_playground_core::real::{RealBackend, RealConfig};
use colab_playground_core::tunnel::{TunnelId, TunnelInfo, TunnelSpec};
use colab_playground_core::{CancelToken, Defaults, Toolchain};
use serde::{Deserialize, Serialize};

#[derive(Clone)]
struct AppState {
    backend: Arc<dyn Backend>,
    jobs: JobStore,
    login: Arc<Mutex<Option<Box<dyn LoginFlow>>>>,
    settings_path: Option<PathBuf>,
    auth_token: Option<String>,
}

type JobStore = Arc<Mutex<HashMap<String, Job>>>;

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

#[derive(Serialize)]
struct Health {
    ok: bool,
    backend: BackendKind,
    version: &'static str,
}

#[derive(Serialize)]
struct ErrorBody {
    error: String,
}

type ApiResult<T> = Result<T, (StatusCode, Json<ErrorBody>)>;

fn error_with(status: StatusCode, error: impl std::fmt::Display) -> (StatusCode, Json<ErrorBody>) {
    (
        status,
        Json(ErrorBody {
            error: error.to_string(),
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
        .map_err(api_error)
}

fn job_view(id: &str, job: &Job) -> JobView {
    JobView {
        id: id.to_owned(),
        kind: job.kind.clone(),
        status: job.status,
        events: job.events.clone(),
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
    jobs.lock().unwrap_or_else(|e| e.into_inner()).insert(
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
                    job.events.push(value);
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

async fn require_token(
    State(state): State<AppState>,
    headers: HeaderMap,
    request: Request,
    next: Next,
) -> Result<axum::response::Response, StatusCode> {
    let Some(expected) = &state.auth_token else {
        return Ok(next.run(request).await);
    };
    if request.uri().path() == "/" {
        return Ok(next.run(request).await);
    }
    let authorized = headers
        .get(axum::http::header::AUTHORIZATION)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.strip_prefix("Bearer "))
        .is_some_and(|token| token == expected);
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
) -> ApiResult<Json<serde_json::Value>> {
    blocking(move || {
        save_settings(
            state.settings_path.as_ref(),
            &WebSettings {
                defaults: defaults.clone(),
            },
        )?;
        state.backend.set_defaults(defaults);
        Ok(())
    })
    .await?;
    Ok(ok())
}

// ---- accounts

async fn accounts(State(state): State<AppState>) -> ApiResult<Json<AccountsView>> {
    blocking(move || state.backend.accounts(&CancelToken::new()))
        .await
        .map(Json)
}

async fn adopt_account(State(state): State<AppState>) -> ApiResult<Json<serde_json::Value>> {
    blocking(move || {
        state
            .backend
            .adopt_active_account(&CancelToken::new())
            .map(|_| ())
    })
    .await?;
    Ok(ok())
}

#[derive(Serialize)]
struct LoginStarted {
    auth_url: String,
}

async fn begin_login(State(state): State<AppState>) -> ApiResult<Json<LoginStarted>> {
    let login = state.login.clone();
    let flow = blocking(move || state.backend.begin_add_account(&CancelToken::new())).await?;
    let auth_url = flow.auth_url().to_owned();
    *login.lock().unwrap_or_else(|e| e.into_inner()) = Some(flow);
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
    let flow = state
        .login
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .take()
        .ok_or_else(|| bad_request("no login is in progress"))?;
    blocking(move || {
        flow.submit_code(&body.code, &CancelToken::new())
            .map(|_| ())
    })
    .await?;
    Ok(ok())
}

async fn cancel_login(State(state): State<AppState>) -> ApiResult<Json<serde_json::Value>> {
    let flow = state
        .login
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .take()
        .ok_or_else(|| bad_request("no login is in progress"))?;
    blocking(move || flow.cancel()).await?;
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

async fn tunnels(State(state): State<AppState>) -> ApiResult<Json<Vec<TunnelInfo>>> {
    blocking(move || Ok(state.backend.tunnels()))
        .await
        .map(Json)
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
        state.backend.run_plugin(spec, events, &cancel)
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

async fn install_plugin_git(
    State(state): State<AppState>,
    Json(body): Json<PluginInstall>,
) -> ApiResult<Json<PluginInfo>> {
    blocking(move || {
        let preview = state
            .backend
            .inspect_plugin_git(&body.location, &CancelToken::new())?;
        state.backend.install_plugin(&preview)
    })
    .await
    .map(Json)
}

async fn install_plugin_folder(
    State(state): State<AppState>,
    Json(body): Json<PluginInstall>,
) -> ApiResult<Json<PluginInfo>> {
    blocking(move || {
        let preview = state
            .backend
            .inspect_plugin_folder(std::path::Path::new(&body.location))?;
        state.backend.install_plugin(&preview)
    })
    .await
    .map(Json)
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

// ---- jobs and update check

async fn jobs(State(state): State<AppState>) -> Json<Vec<JobView>> {
    let jobs = state.jobs.lock().unwrap_or_else(|e| e.into_inner());
    Json(jobs.iter().map(|(id, job)| job_view(id, job)).collect())
}

async fn job(State(state): State<AppState>, Path(id): Path<String>) -> ApiResult<Json<JobView>> {
    let jobs = state.jobs.lock().unwrap_or_else(|e| e.into_inner());
    let job = jobs.get(&id).ok_or_else(|| not_found("job not found"))?;
    Ok(Json(job_view(&id, job)))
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
        .route("/", get(|| async { Html(INDEX) }))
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
        .route("/api/runtimes/provision", post(provision_runtime))
        .route("/api/runtimes/stop", post(stop_runtime))
        .route("/api/runtimes/extend", post(extend_runtime))
        .route("/api/runtimes/auto-stop", post(set_auto_stop))
        .route("/api/runtimes/auto-stop/cancel", post(cancel_auto_stop))
        .route("/api/guard/poll", post(guard_poll))
        .route("/api/tunnels", get(tunnels))
        .route("/api/tunnels/open", post(open_tunnel))
        .route("/api/tunnels/close", post(close_tunnel))
        .route("/api/plugins", get(plugins))
        .route("/api/plugins/template/{id}", get(plugin_template))
        .route("/api/plugins/run", post(run_plugin))
        .route("/api/plugins/enabled", post(set_plugin_enabled))
        .route("/api/plugins/remove", post(remove_plugin))
        .route("/api/plugins/install/git", post(install_plugin_git))
        .route("/api/plugins/install/folder", post(install_plugin_folder))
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
    let app = build_app(AppState {
        backend,
        jobs: Arc::new(Mutex::new(HashMap::new())),
        login: Arc::new(Mutex::new(None)),
        settings_path: settings_file,
        auth_token,
    });
    let address: SocketAddr = listen.parse().unwrap_or_else(|error| {
        eprintln!("invalid listen address {listen:?}: {error}");
        std::process::exit(2);
    });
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
}
