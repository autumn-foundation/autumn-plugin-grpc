# ADR 0010 — buffa messages without a crate feature

- Status: accepted
- Date: 2026-11-29

## Context

Users ask about [buffa](https://crates.io/crates/buffa), a pure-Rust
protobuf library with editions and zero-copy views. buffa 0.9 has no tonic
codec and no service codegen.

The plugin does not touch messages. `GrpcPlugin::service` takes any
`Service<http::Request<TonicBody>> + NamedService`. A client is any
`Fn(GrpcChannel) -> T`. Health, reflection and metrics read descriptor
bytes and HTTP framing. In library code, prost decodes only the
descriptor sets (`methods_from_descriptors`). `tonic-health` and
`tonic-reflection` need prost too, so a buffa decode there removes no
dependency.

## Decision

- No `buffa` crate feature and no library change. buffa, buffa-codegen,
  buffa-descriptor and tonic-build are dev-dependencies only. A release
  is not necessary.
- The README section "Use buffa" shows a codec (`tests/buffa/codec.rs`)
  and a `build.rs` generator (`generate_buffa` in `tests/codegen.rs`).
  The generator makes buffa messages with `buffa-codegen` and tonic stubs
  with `tonic_build::manual`, from the descriptor set.
- The generated code is checked in under `tests/buffa/generated/`.
  `tests/codegen.rs` fails when it is stale.
- `tests/buffa.rs` serves and calls the buffa service through the plugin,
  with buffa and prost peers, metrics, reflection and `GrpcClient<T>`.
  `examples/buffa.rs` is the runnable app.
- The README snippets are excerpts. `tests/doc_snippets.rs` fails when a
  line is not in its source file.

## Consequences

- A buffa or tonic-build change that breaks the path fails CI here.
- Users copy about 60 lines of codec and a generator. The generator maps
  types for one proto package only.
- If buffa adds tonic codegen, replace the generator and update the
  README. Ship `BuffaCodec` in the library only if users ask for it.
