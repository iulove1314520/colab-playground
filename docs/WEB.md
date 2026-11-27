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

`COLAB_PLAYGROUND_WEB_TOKEN` is equivalent to `--auth-token`. The browser page asks for the token once and stores it in local storage. Binding to localhost is not enough by itself once a reverse proxy forwards external traffic.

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

Colab runtime port forwards listen on the server's loopback interface. They do not need separate public ports: the web server exposes each live tunnel through the same authenticated origin as the UI:

```text
/proxy/{tunnel-id}/...
```

For example, a plugin endpoint forwarded as tunnel `1` can be reached as `https://colab.example.com/proxy/1/v1`. The proxy forwards arbitrary HTTP methods, request bodies and streaming response bodies. The web UI automatically uses these same-origin proxy URLs for plugin endpoints and tunnel cards. Bearer credentials and cookies used by the management UI are not forwarded to the runtime endpoint. If the runtime service itself needs an `Authorization` header (for example a plugin API key), send it as `X-Colab-Endpoint-Authorization`; the proxy rewrites only that header into the upstream `Authorization` header.

The proxy is for HTTP services (OpenAI-compatible APIs, web chats, health endpoints). It does not expose arbitrary TCP or non-HTTP protocols.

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

## API notes

API errors are JSON and include the machine-readable core error `kind`, validation `params`, and a suggested `next_step` when available. Validation errors use HTTP 400, missing objects 404, state conflicts 409, upstream HTTP failures 502, and timeout-like failures 504.

The web implementation intentionally does not migrate desktop-only operating-system integration: native self-update installation/relaunch, OS light/dark theme detection, native window controls, and OS keyring UI prompts. Update checking is available, but upgrading a deployed web service is deliberately left to the server package/process manager. Web settings are browser/server-side rather than the desktop app's language/theme settings.

In-memory job history is cleared when the service restarts; runtime/account/session state is persisted by the core backend as in the desktop app.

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
