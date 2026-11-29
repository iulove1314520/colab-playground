# Web deployment

`colab-playground-web` is a reverse-proxy friendly HTTP interface built on the same core backend as the desktop app. It serves a browser UI at `/` and JSON endpoints under `/api/`.

```sh
cargo run -p colab-playground-web -- --mock
cargo run -p colab-playground-web --release -- --real --listen 127.0.0.1:8080
```

The web interface currently covers the native app's core workflows: environment probing and CLI installation, Google account add/adopt/switch/remove, usage and cost guards, runtime create/list/stop/extend/auto-stop, port forwards, plugin install/run/enable/remove, Hugging Face search/file lookup, and secrets such as `hf_token`. Long provisioning, CLI-install and plugin-run operations are cancellable jobs under `/api/jobs`.

## Security

The API can spend Colab compute units and stop runtimes. Do not expose it without authentication. Either configure authentication in the reverse proxy or start the server with a bearer token:

```sh
colab-playground-web --real --listen 127.0.0.1:8080 --auth-token 'change-me'
```

`COLAB_PLAYGROUND_WEB_TOKEN` is equivalent to `--auth-token`. The browser page asks for the token once and stores it in session storage for that tab. Binding to localhost is not enough by itself once a reverse proxy forwards external traffic. Always configure the built-in bearer token when the reverse proxy itself uses cookie-based SSO: proxied runtime endpoints share the deployment origin, and the bearer check prevents those pages from inheriting the SSO session.

## Reverse proxy

A minimal Caddy configuration is:

```caddy
colab.example.com {
    reverse_proxy 127.0.0.1:8080
}
```

Nginx equivalent:

```nginx
location / {
    proxy_pass http://127.0.0.1:8080;
    proxy_set_header Host $host;
    proxy_set_header X-Forwarded-Proto $scheme;
}
```

The app uses ordinary HTTP requests and browser polling, so no WebSocket-specific proxy rules are needed.

## Deployed endpoints and port forwarding

Colab runtime port forwards listen on the server's loopback interface. They do not need separate public ports: the web server exposes each live tunnel through the same origin as the UI, protected by a tunnel-scoped capability token:

```text
/proxy/{capability-token}/{tunnel-id}/...
```

For example, a plugin endpoint forwarded as tunnel `1` can be reached through the capability URL shown by the UI, shaped like `https://colab.example.com/proxy/{capability-token}/1/v1`. The proxy forwards arbitrary HTTP methods, request bodies up to 100 MiB and streaming response bodies. It does not follow redirects server-side; root-relative redirects back to the forwarded service are rewritten so they stay under the tunnel prefix. The web UI automatically uses these same-origin proxy URLs for plugin endpoints and tunnel cards. The capability token authorizes only that tunnel, not the management API. Bearer credentials and cookies used by the management UI are not forwarded to the runtime endpoint; because they cannot be distinguished from endpoint cookies, cookie-based endpoint authentication is not supported through this proxy. If the runtime service itself needs an `Authorization` header (for example a plugin API key), send it as `X-Colab-Endpoint-Authorization`; the proxy rewrites only that header into the upstream `Authorization` header.

The proxy is for HTTP services (OpenAI-compatible APIs, web chats, health endpoints). It does not expose arbitrary TCP or non-HTTP protocols. Runtime endpoint pages are same-origin with the control plane by design; treat them as trusted content, keep the built-in bearer token enabled, and do not proxy services you do not control.

## Production service example

Build once on the server:

```sh
cargo build --release -p colab-playground-web
install -Dm755 target/release/colab-playground-web /usr/local/bin/colab-playground-web
```

A minimal systemd unit:

```ini
[Unit]
Description=Colab Playground Web
After=network-online.target

[Service]
Type=simple
User=colab-playground
Environment=COLAB_PLAYGROUND_WEB_TOKEN=change-me
ExecStart=/usr/local/bin/colab-playground-web --real --listen 127.0.0.1:8080
Restart=on-failure

[Install]
WantedBy=multi-user.target
```

Run it as the user that owns the Colab CLI credentials. Keep `--listen` on loopback when a reverse proxy terminates TLS and external traffic. If you deliberately bind a non-loopback address without a token, startup prints a warning.

A login flow expires after 10 minutes if it is neither submitted nor cancelled.

## API notes

API errors are JSON and include the machine-readable core error `kind`, validation `params`, and a suggested `next_step` when available. Validation errors use HTTP 400, missing objects 404, state conflicts 409, upstream HTTP failures 502, and timeout-like failures 504.

The web implementation intentionally does not migrate desktop-only operating-system integration: native self-update installation/relaunch, OS light/dark theme detection, native window controls, and OS keyring UI prompts. Update checking is available, but upgrading a deployed web service is deliberately left to the server package/process manager. Web settings are browser/server-side rather than the desktop app's language/theme settings.

In-memory job history is cleared when the service restarts; runtime/account/session state is persisted by the core backend as in the desktop app. Each job keeps at most 1,000 events in memory, and the job list returns only the latest 30 events per job; fetch the individual job for the retained detail.

The service is a single-admin control plane like the desktop app, not a multi-user workspace: every authenticated client shares the same Colab accounts, runtimes, plugins, jobs and secrets. Issue separate deployments or separate bearer tokens only as operational boundaries, not as permission isolation.

## Configuration

Default cost/runtime policy is persisted in `web-settings.json` in `${XDG_CONFIG_HOME:-~/.config}/colab-playground` on Linux. `COLAB_PLAYGROUND_CONFIG_DIR` replaces that directory. Runtime state, account metadata and plugins use the same core data directory as the desktop app.

Useful startup flags:

```text
--listen HOST:PORT       bind address, default 127.0.0.1:8080
--mock / --real          backend selection
--auth-token TOKEN       require Bearer authentication
--wsl-distro NAME        WSL distribution for Windows hosts
--colab-path PATH        explicit colab CLI path
--colab-python PATH      explicit Python interpreter for colab
```
