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
