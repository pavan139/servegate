# ServeGate

[![ci](https://github.com/pavan139/servegate/actions/workflows/ci.yml/badge.svg)](https://github.com/pavan139/servegate/actions/workflows/ci.yml) ![license: MIT](https://img.shields.io/badge/license-MIT-blue)

This gateway sits in front of a model server and is written in Go with only the standard library. It provides deadline-aware microbatching, fair per-tenant admission, cancellation and circuit breaking. The backend is deterministic CPU work, so the results describe the queue and the batching, not model throughput.

Start the gateway, send a request, then check the queue and batch metrics:

```sh
go run ./cmd/servegate serve --listen 127.0.0.1:8080
```

From another terminal:

```sh
curl -H 'X-Tenant-ID: demo' -H 'Content-Type: application/json' \
  --data-binary @loadtests/request.json http://127.0.0.1:8080/v1/infer
curl http://127.0.0.1:8080/metrics
```

`X-Timeout-Ms` can shorten the request budget. `X-Tenant-ID` is a caller-supplied label in this lab; an authenticated service would derive that identity before admission. The default backend does deterministic SHA-256 CPU work. That gives the scheduler measurable work, but the timings say nothing about model throughput.

## How a request is handled

One scheduler goroutine owns the tenant queues. A request holds its global admission permit until it has left the scheduler and the backend, even if the client has already disconnected. Each tenant has an outstanding-request limit, tenants take turns round robin, and each tenant's queue is ordered earliest deadline first.

```mermaid
flowchart TD
    H[Bounded HTTP JSON and request context] --> A[Global and tenant admission]
    A --> Q[Tenant deadline queues]
    Q --> R[Round-robin selection]
    R --> B[Size wait or deadline-triggered batch]
    B --> W[Fixed backend worker pool]
    W --> C[Generational circuit breaker]
    C --> T[Operator-approved safe retry]
    T --> F[Backend adapter]
    F --> O[Response binding and caller context]
    X[Cancellation and drain] --> Q
    X --> W
```

A batch flushes when it reaches its size limit, when the collection window expires, when a member's deadline is close, or when the gateway drains. If one member cancels, the others keep running; if every member cancels, the gateway cancels the cooperative batch context. Late backend results are rejected. An arbitrary stuck Go function still needs to return before its worker can be reused.

A retry needs both the operator setting `RetrySafe=true` and an adapter error classified as transient. The request cannot enable retries. Breaker permits carry generations, so an old completion cannot close a newer open circuit. Closing the gateway rejects new requests, drains accepted work, and cancels cooperative workers if its close deadline expires.

The defaults are batch size eight, two workers, 128 outstanding requests globally, 32 per tenant, 16 active tenant labels, and a 2 ms collection window. Fairness is by request count; it does not give tenants equal token or compute budgets. [Admission and shutdown](ops/admission-and-shutdown.md) lists the other caps and the state transitions.

## Benchmark

The saved [loopback run](benchmarks/evaluation.json) used the same 128 inputs, 16 clients and CPU work for both load variants. Batch size one made 128 backend calls; batch size eight made 16. In that run, elapsed time was 9.4288 ms with batch size one and 13.7142 ms with batch size eight, so the batched run was slower despite making fewer calls. Timings this small vary between runs, and a rerun of `evaluate` can reverse their order. The batched call count can vary too, because a partial batch can flush at the end of its collection window. The JSON keeps client errors and the denominators for all attempted requests.

Runs with a latch-controlled backend also show queued cancellation and a fifteen-request `A, B, C` service rotation. The [saturation notes](ops/saturation-runs.md) have the timings, latency quantiles, fairness scope and environment details.

```sh
GOFLAGS=-p=2 GOMAXPROCS=2 go test -race -count=1 ./...
go vet ./...
go run ./cmd/servegate demo --output artifacts/demo.json
go run ./cmd/servegate evaluate --output artifacts/evaluation.json
go build -trimpath -o build/servegate ./cmd/servegate
```

Use Go 1.23 or later. The recorded race run used Go 1.25.1 and ran 26 top-level tests, none skipped. The race detector needs a working C compiler. The module uses the standard library and downloads no backend model.

## Source and operating notes

- `gateway/` holds admission, queues, batching, the breaker, HTTP handling and their race tests.
- `experiment/` runs the loopback and controlled-backlog workloads.
- `cmd/servegate/` exposes `serve`, `demo` and `evaluate`.
- `loadtests/request.json` is the small HTTP request above; `benchmarks/` keeps recorded runs.
- [Request path](ops/request-path.md) and [race checks](ops/race-checks.md) connect the implementation to its invariants.

`python hack/check_gateway.py --require-lint --wheel --go /path/to/real/go` runs the full set of local checks. For this Go module, `--wheel` checks a built binary from a separate directory. [Distributing the gateway](ops/distributing-gateway.md) describes that binary and its source checks.
