# Changelog

## [Unreleased]

## [0.5.0] - 2026-12-16

### Changed

- **Breaking:** Support `autumn-web` 0.12. The plugin now needs `autumn-web`
  0.12. Apps on `autumn-web` 0.11 stay on 0.4.0.

### Documentation

- README "Use buffa": serve and call services with
  [buffa](https://crates.io/crates/buffa) messages. A codec and a
  `build.rs` generator, checked in CI by `tests/buffa.rs` and
  `examples/buffa.rs`. No library change (ADR 0010).

## [0.4.0] - 2026-11-20

### Changed

- **Breaking:** Support `autumn-web` 0.11. The plugin now needs `autumn-web`
  0.11. Apps on `autumn-web` 0.10 stay on 0.3.0.

## [0.3.0] - 2026-11-06

### Changed

- **Breaking:** Support `autumn-web` 0.10. The plugin now needs `autumn-web`
  0.10 and Rust 1.97. Apps on `autumn-web` 0.9 stay on 0.2.0.

## 0.2.0 — 2026-10-31

- Requires `autumn-web` 0.9 (`SUPPORTED_AUTUMN_WEB = "0.9"`).
  0.1.x stays on 0.8.

## 0.1.0 — 2026-10-05

- `GrpcPlugin`: serve tonic 0.14 services on a dedicated HTTP/2 listener.
- Health service, server reflection (v1 and v1alpha).
- Autumn health indicator and `grpc_server_*` metrics with bounded labels.
- Graceful drain with a grace period and forced close.
- `[grpc]` configuration with profile layering and env overrides.
- `add_service_with` (build from `AppState`), `AppState` in requests.
- `guard`, `guard_interceptor` and `public` set the route classification.
  `layer` and `interceptor` wrap user services without a classification.
- `GrpcServers` in `AppState` for apps with more than one server.
- Safe transport defaults: 200 streams, 1024 local resets, 1000
  connections, HTTP/2 keepalive, 10 s TLS handshake timeout, 16 KiB
  requests for health and reflection. Loopback bind in `dev`/`test`.
- Health follows Autumn readiness. The drain runs in its own task.
- `tls` feature: TLS and mTLS from PEM files.
- `multiplex` feature and `listener = "shared"`: serve gRPC on Autumn's
  HTTP port (ADR 0008).
- `client` feature: `GrpcPlugin::client(name, build)`, the
  `GrpcClient<T>` and `GrpcClients` extractors, and
  `[grpc.clients.<name>]` (`endpoint`, `timeout_ms`,
  `connect_timeout_ms`, `tls.*`). Lazy connect. Calls send the request
  ID, `traceparent` and a `grpc-timeout` from the time left on the
  request. `.or_http()` maps `tonic::Status` to HTTP. `grpc_client_*`
  metrics. `client_double` for tests (ADR 0009).
- Requires `autumn-web` 0.8. A plugin on a named section declares its
  routes with the method `GRPC:<section>`, because Autumn 0.8 refuses
  duplicate declared routes across plugins.
