# OpenCode Rust Server (Opt-in)

This is an opt-in Rust HTTP server intended to reach API parity with the existing TypeScript server.

## Run

```bash
cargo run -- --hostname 127.0.0.1 --port 4096
```

To add CORS origins:

```bash
cargo run -- --cors http://localhost:5173 --cors https://app.example.com
```

## Auth

Set basic auth credentials via:

```bash
OPENCODE_SERVER_PASSWORD=your-password OPENCODE_SERVER_USERNAME=opencode cargo run
```

## OpenAPI

`/doc` serves a simple HTML view of the OpenAPI spec and `/openapi.json` serves the raw JSON.
The spec is embedded from `packages/sdk/openapi.json`.
