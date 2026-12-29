# alumna-nats Changelog

## 0.4.0 - 2026-12-29

### Added

* **Dynamic subject routing & binary WebSocket fan-out (`alumna_nats/bus.av`):** extended `NatsBus.start_fanout` so passing `topic: ""` routes each NATS message dynamically to `msg.subject` (for wildcard subscriptions such as `"*"` or `"rides.>"`), and passing `binary: true` forwards payloads via `Connections.send_topic_bytes`.

### Changed

* Updated `alumna` dependency to `v0.5.0`.

## 0.3.0 - 2026-12-25

### Added

* **Complete Avant rewrite (`alumna_nats.av`, `alumna_nats/`):** thread-safe `const class NatsBus` providing core pub/sub, competing worker queue groups, synchronous request/reply, zero-copy `publish_bytes` / `request_bytes`, JetStream (`bus.jetstream()`), and Alumna `after_commit_hook` + `start_fanout` WebSocket fan-out bridge into `alumna.Connections` (`>= v0.86.0`).
* **Optimizations (`alumna_nats/validate.av`, `alumna_nats/bus.av`):** single-pass `validate_subject` (+12.9% `publish`), zero-copy `Buf -> Bytes` in `publish_json` (+9.9%), and precomputed event subjects in `after_commit_hook`.
* **Security hardening (`alumna_nats/validate.av`):** fixed `sanitize_error` to terminate authority scanning at `,` and quotes so credentials across comma-separated NATS cluster URLs are fully redacted.
* **Tests, benchmarks & CI:** offline unit suite (**100% lines, 100% statements, 100% branches, 100% functions** across all files with in-process mock NATS wire server), live NATS 2 API suite (32 assertions, 75% standalone line coverage, 93% on `bus.av`), `--mutate-min 90` CI mutation gate (73/77 = 94% killed), upstream SHA-256 verified `nats.c v3.15.0` CI build, and `bench/bench_alumna_nats.av` (`2.34M msgs/s` `publish`, `2.56M msgs/s` `publish_bytes`, `1.33M msgs/s` `publish_json`, `859k msgs/s` 8-thread `publish`, `8.85 MiB` peak RSS).
