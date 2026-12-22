# alumna-nats Changelog

## 0.3.0 - 2026-12-22

### Added

* **Complete Avant rewrite (`alumna_nats.av`, `alumna_nats/`):** thread-safe `const class NatsBus` providing core pub/sub, competing worker queue groups, synchronous request/reply, zero-copy `publish_bytes` / `request_bytes`, JetStream (`bus.jetstream()`), and Alumna `after_commit_hook` + `start_fanout` WebSocket fan-out bridge into `alumna.Connections` (`>= v0.86.0`).
* **Tests, benchmarks & CI:** 49 offline unit assertions, live NATS 2 API tests, `bench/bench_alumna_nats.av` (`1.93M msgs/s` single-thread publish, `964k msgs/s` `publish_json`, `856k msgs/s` 8-thread publish), and GitHub Actions CI.
