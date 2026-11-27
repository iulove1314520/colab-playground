# Web deployment

`colab-playground-web` is a reverse-proxy friendly HTTP interface built on the same core backend as the desktop app.

```sh
cargo run -p colab-playground-web -- --mock
cargo run -p colab-playground-web --release -- --real --listen 127.0.0.1:8080
```

The server renders a small browser UI at `/` and exposes JSON endpoints under `/api/`. Keep it bound to localhost and terminate authentication/TLS in the reverse proxy. A minimal Caddy configuration is:

```caddy
colab.example.com {
    reverse_proxy 127.0.0.1:8080
}
```

Current endpoints cover health, accounts, usage, runtime listing/stopping, tunnels and installed plugins. This is the first migration step, not feature parity with the native UI.
