//! Reverse-proxy friendly HTTP API and browser UI.
//!
//! The core backend is synchronous, so every operation that can block is run on
//! Tokio's blocking thread pool. This binary exposes only local application
//! state and explicit user actions; put authentication in the reverse proxy or
//! bind it to localhost when exposing it.

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use axum::Router;
use axum::extract::{Json, State};
use axum::http::StatusCode;
use axum::response::Html;
use axum::routing::{get, post};
use colab_playground_core::accounts::AccountsView;
use colab_playground_core::backend::{
    AccountUsageView, Backend, BackendKind, RuntimeRef, RuntimesView, StopOptions,
};
use colab_playground_core::mock::{MockBackend, MockConfig};
use colab_playground_core::plugins::PluginInfo;
use colab_playground_core::real::{RealBackend, RealConfig};
use colab_playground_core::tunnel::TunnelInfo;
use colab_playground_core::{CancelToken, Defaults};
use serde::Serialize;

#[derive(Clone)]
struct AppState {
    backend: Arc<dyn Backend>,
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

fn api_error(error: impl std::fmt::Display) -> (StatusCode, Json<ErrorBody>) {
    (
        StatusCode::INTERNAL_SERVER_ERROR,
        Json(ErrorBody {
            error: error.to_string(),
        }),
    )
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

async fn health(State(state): State<AppState>) -> Json<Health> {
    Json(Health {
        ok: true,
        backend: state.backend.kind(),
        version: env!("CARGO_PKG_VERSION"),
    })
}

async fn accounts(State(state): State<AppState>) -> ApiResult<Json<AccountsView>> {
    blocking(move || state.backend.accounts(&CancelToken::new()))
        .await
        .map(Json)
}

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
    Ok(Json(serde_json::json!({ "ok": true })))
}

async fn tunnels(State(state): State<AppState>) -> ApiResult<Json<Vec<TunnelInfo>>> {
    blocking(move || Ok(state.backend.tunnels()))
        .await
        .map(Json)
}

async fn plugins(State(state): State<AppState>) -> ApiResult<Json<Vec<PluginInfo>>> {
    blocking(move || Ok(state.backend.plugins()))
        .await
        .map(Json)
}

const INDEX: &str = r#"<!doctype html>
<html lang="zh-CN">
<head>
  <meta charset="utf-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1" />
  <title>Colab Playground Web</title>
  <style>
    body { margin: 0; font-family: system-ui, sans-serif; background: #101318; color: #e8edf3; }
    main { max-width: 1100px; margin: 0 auto; padding: 24px; }
    h1 { font-size: 24px; } h2 { font-size: 17px; margin-top: 28px; }
    button { border: 0; border-radius: 8px; padding: 8px 12px; background: #3b82f6; color: white; cursor: pointer; }
    .card { background: #181d25; border: 1px solid #2a3240; border-radius: 12px; padding: 14px; margin: 10px 0; }
    .muted { color: #97a3b4; font-size: 13px; }
    pre { overflow: auto; white-space: pre-wrap; }
  </style>
</head>
<body><main>
  <h1>Colab Playground Web</h1>
  <div class="muted" id="health">加载中…</div>
  <h2>账号</h2><div id="accounts"></div>
  <h2>用量 <button onclick="refreshUsage()">刷新</button></h2><div id="usage"></div>
  <h2>运行时 <button onclick="load()">刷新</button></h2><div id="runtimes"></div>
  <h2>端口转发</h2><div id="tunnels"></div>
  <h2>插件</h2><div id="plugins"></div>
</main>
<script>
const esc = (v) => String(v ?? '').replace(/[&<>"]/g, c => ({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;'}[c]));
async function api(path, options) {
  const response = await fetch(path, options);
  const text = await response.text();
  let data = text ? JSON.parse(text) : null;
  if (!response.ok) throw new Error(data?.error || response.statusText);
  return data;
}
function cards(items, render, empty) {
  return items.length ? items.map((item, index) => render(item, index)).join('') : `<div class="card muted">${empty}</div>`;
}
async function load() {
  try {
    const health = await api('/api/health');
    document.getElementById('health').textContent = `backend: ${health.backend} · version: ${health.version}`;
    const accounts = await api('/api/accounts');
    document.getElementById('accounts').innerHTML = cards(accounts.accounts, a =>
      `<div class="card"><b>${esc(a.email || a.id)}</b> ${accounts.active === a.id ? '<span class="muted">active</span>' : ''}<br><span class="muted">${esc(a.id)}</span></div>`,
      '暂无账号');
    const usage = await api('/api/usage');
    document.getElementById('usage').innerHTML = cards(usage, u =>
      `<div class="card"><b>${esc(u.email || u.account)}</b><pre>${esc(JSON.stringify(u.snapshot, null, 2))}</pre></div>`,
      '暂无用量数据');
    const runtimes = await api('/api/runtimes');
    window.runtimeRefs = runtimes.runtimes.map(r => r.id);
    document.getElementById('runtimes').innerHTML = cards(runtimes.runtimes, (r, i) =>
      `<div class="card"><b>${esc(r.id.name || r.id.endpoint)}</b><br><span class="muted">${esc(r.hardware)} · ${esc(r.account_email || r.id.account)} · ${esc(r.region || 'unknown region')}</span><pre>${esc(JSON.stringify(r, null, 2))}</pre><button onclick="stopRuntime(${i})">停止</button></div>`,
      '暂无运行时');
    const tunnels = await api('/api/tunnels');
    document.getElementById('tunnels').innerHTML = cards(tunnels, t => `<div class="card"><pre>${esc(JSON.stringify(t, null, 2))}</pre></div>`, '暂无端口转发');
    const plugins = await api('/api/plugins');
    document.getElementById('plugins').innerHTML = cards(plugins, p => `<div class="card"><b>${esc(p.manifest?.name || p.manifest?.id || 'plugin')}</b><pre>${esc(JSON.stringify(p.manifest, null, 2))}</pre></div>`, '暂无插件');
  } catch (error) {
    document.getElementById('health').textContent = error.message;
  }
}
async function refreshUsage() { await api('/api/usage/refresh', { method: 'POST' }); await load(); }
async function stopRuntime(index) {
  if (!confirm('停止这个 runtime 并结束计费？')) return;
  await api('/api/runtimes/stop', { method: 'POST', headers: { 'content-type': 'application/json' }, body: JSON.stringify(window.runtimeRefs[index]) });
  await load();
}
load();
</script>
</body></html>"#;

fn backend_from_args(mock: bool) -> colab_playground_core::Result<Arc<dyn Backend>> {
    if mock {
        let config = MockConfig::interactive(Duration::from_millis(100));
        Ok(Arc::new(MockBackend::new(config)))
    } else {
        Ok(Arc::new(RealBackend::new(RealConfig::for_app(
            Defaults::default(),
        )?)?))
    }
}

#[tokio::main]
async fn main() {
    let mut listen = "127.0.0.1:8080".to_owned();
    let mut mock = std::env::var("COLAB_PLAYGROUND_BACKEND").is_ok_and(|v| v == "mock");
    if cfg!(debug_assertions) && std::env::var("COLAB_PLAYGROUND_BACKEND").is_err() {
        mock = true;
    }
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
            _ if arg.starts_with("--listen=") => {
                listen = arg.trim_start_matches("--listen=").to_owned();
            }
            "--help" | "-h" => {
                println!("Usage: colab-playground-web [--mock|--real] [--listen HOST:PORT]");
                return;
            }
            _ => {
                eprintln!("unknown argument {arg:?}");
                std::process::exit(2);
            }
        }
    }
    let backend = backend_from_args(mock).unwrap_or_else(|error| {
        eprintln!("failed to initialise backend: {error}");
        std::process::exit(1);
    });
    let app = Router::new()
        .route("/", get(|| async { Html(INDEX) }))
        .route("/api/health", get(health))
        .route("/api/accounts", get(accounts))
        .route("/api/usage", get(usage))
        .route("/api/usage/refresh", post(refresh_usage))
        .route("/api/runtimes", get(runtimes))
        .route("/api/runtimes/stop", post(stop_runtime))
        .route("/api/tunnels", get(tunnels))
        .route("/api/plugins", get(plugins))
        .with_state(AppState { backend });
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
