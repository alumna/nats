# Alumna NATS

NATS messaging and cross-process WebSocket fan-out for the [Alumna Backend](https://github.com/alumna/backend) framework in Avant, backed by the thread-safe `nats.Client` from [avant-lang/nats](https://github.com/avant-lang/nats).

`NatsBus` is a single process-wide `const class` providing:

- Core NATS pub/sub (`publish`, `publish_bytes`, `publish_json`, `subscribe`, `flush`, `drain`) and JetStream (`bus.jetstream()`)
- Competing worker queue groups (`queue_subscribe`)
- Synchronous request/reply (`request`)
- Alumna `after_commit_hook` + `start_fanout` WebSocket fan-out bridge into `alumna.Connections`

## Contents

- [Quick Start](#quick-start)
- [Installation](#installation)
- [Connection & Validation](#connection--validation)
- [Pub/Sub, Queue Groups & Request/Reply](#pubsub-queue-groups--requestreply)
- [Alumna WebSocket Fan-Out](#alumna-websocket-fan-out)
- [Safety & Concurrency](#safety--concurrency)
- [Benchmarks](#benchmarks)
- [Testing and CI](#testing-and-ci)
- [License](#license)

## Quick Start

```avant
import alumna_nats
import std.time

fn main {
  bus = alumna_nats.connect("nats://127.0.0.1:4222") else e {
    panic(e.message())
  }
  defer bus.close()

  sub = bus.subscribe("orders.>") else e { panic(e.message()) }
  defer sub.close()

  bus.publish("orders.created", "{\"id\":1}") else e { panic(e.message()) }
  bus.flush() else e { panic(e.message()) }

  msg = sub.next_msg(timeout_ms: 2000) else e { panic(e.message()) }
  print("${msg.subject}: ${msg.data}\n")
}
```

## Installation

Add `alumna_nats` to your `avant.toml` and opt into linking `nats`'s C shim (requires `libnats-dev` / `nats.c` installed):

```toml
[dependencies]
alumna = { git = "https://github.com/alumna/backend.git", rev = "master" }
alumna_nats = { git = "https://github.com/alumna/nats.git", rev = "master" }

[link]
nats = "source"
```

Then run `avant fetch`. Requires Avant `>= v0.86.0`.

## Connection & Validation

```avant
bus = alumna_nats.connect("nats://127.0.0.1:4222", timeout: time.Duration.seconds(5))
// or:
bus = alumna_nats.from_env("NATS_URL")
```

- URLs accept `nats://` and `tls://`, rejecting control characters, whitespace, quotes, and backslashes.
- Publish subjects reject empty strings, whitespace, control characters, empty tokens (`..`), and wildcards (`*`, `>`).
- Subscribe subjects enforce valid NATS wildcard token rules (`*` as a whole token, `>` only as the final token).
- Credentials (`user:pass@`) in error messages are stripped to `***@`.

## Pub/Sub, Queue Groups & Request/Reply

- `bus.publish(subject, payload)` / `bus.publish_bytes(subject, payload: Bytes)` — zero-allocation subject validation + direct `String` or zero-copy `Bytes` publish.
- `bus.publish_json(subject, data)` — encodes any Alumna `AnyData` / `Record` to JSON and publishes.
- `bus.subscribe(subject)` / `bus.queue_subscribe(subject, queue)` — core fan-out or competing queue-group workers.
- `bus.request(subject, payload, timeout:)` / `bus.request_bytes(subject, payload: Bytes, timeout:)` — synchronous request/reply with `time.Duration` timeout.
- `bus.jetstream(timeout:)` — returns a thread-safe `const class nats.JetStream` handle for durable streams, push/pull consumers, `ack`/`nak`, and KV buckets.
- `bus.flush(timeout:)` / `bus.drain(timeout:)` / `bus.close()` — graceful delivery and shutdown.

## Alumna WebSocket Fan-Out

Wire any Alumna `Service` to broadcast CRUD commits across all application processes:

```avant
import alumna { App, Connections, Schema, ServiceConfig }
import alumna_nats
import alumna_nats.bus { StopFlag }
import std.sync

conns = Connections.memory()
stop_flag = sync.Mutex(StopFlag).new(StopFlag.new())
fanout = bus.start_fanout("messages.>", conns, "messages", stop_flag) else e { panic(e.message()) }
hook = bus.after_commit_hook("messages") else e { panic(e.message()) }

app = App.new()
  .memory("/messages", schema: Schema.new().str("body", min_length: 1), setup: (s: ServiceConfig) {
    _ = s.after_commit(hook)
  })
```

Each commit publishes `{"event":"created"|"updated"|"patched"|"removed","path":"...","result":...}` directly from a single `Buf` without intermediate JSON string allocations.

## Safety & Concurrency

- **Thread-safe `const class`:** Share one `NatsBus` across all Alumna HTTP/WebSocket worker threads and `spawn` tasks.
- **GC safepoint safety:** All blocking NATS operations run under `fun blocking` in `avant-lang/nats`.
- **Credential sanitization:** URLs in error messages (including comma-separated cluster server lists) have `user:pass@` stripped to `***@`.
- **JetStream:** Durable JetStream contexts are available directly via `bus.jetstream(timeout:)` backed by `avant-lang/nats` `v0.3.0`.

## Benchmarks

Measured against local Docker `nats:2-alpine` with Avant `v0.86.0` (`--release --cpu=native`), median of 3 rounds (`bench/bench_alumna_nats.av`, 32-byte payload):

| Workload | Throughput (msgs/s) | Peak RSS (`VmHWM`) |
| --- | ---: | ---: |
| Single-thread `publish` (single-pass subject validation) | **2,335,930** *(peak 2,411,207)* | 8.85 MiB |
| Single-thread `publish_bytes` (zero-copy `Bytes`) | **2,557,675** *(peak 2,665,032)* | 8.85 MiB |
| Single-thread `publish_json` (Alumna `Record` → `Buf` → `Bytes`) | **1,326,471** *(peak 1,397,350)* | 8.85 MiB |
| 8-thread concurrent `publish` | **859,012** *(peak 887,531)* | 8.85 MiB |

## Testing and CI

- **Offline unit suite (no NATS server required):** `avant test --coverage tests/unit/` (**100% lines, 100% statements, 100% branches, 100% functions** across every file via an in-process mock NATS wire server).
- **Live NATS 2 top-down API suite:** `NATS_URL=nats://127.0.0.1:4222 avant test --coverage tests/api/test_live_nats_api.av` (32 assertions; **75% lines, 81% branches, 94% functions** standalone against live NATS 2, with `alumna_nats.av` at **100%** and `bus.av` at **93%**).
- **Mutation testing gate:** `avant test --mutate --jobs 4 --mutate-filter /alumna_nats --mutate-min 90 tests/unit/` (**73/77 = 94% killed**, 97% on `validate.av`).
- **CI:** `.github/workflows/ci.yml` builds upstream SHA-256 verified `nats.c v3.15.0` (with TLS host verification and compiler hardening), runs `avant format --check`, offline unit coverage, the `--mutate-min 90` mutation gate, and live NATS 2 API tests.

## License

MIT — see [LICENSE](LICENSE).
