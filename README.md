# Nura Mobility Assignment  
## Reliable Ordered WebSocket Client

---

## Overview

This project implements a fault-tolerant WebSocket client in Go for the Nura backend assignment.

The client is designed to reliably process messages even when:

- WebSocket responses are dropped
- Connections terminate unexpectedly
- Messages arrive out of order
- The server intentionally injects failures

Despite these failure conditions, the system guarantees that all printed counters are:

- Complete
- Ordered
- Monotonically increasing

The implementation combines:

- WebSocket-based real-time delivery
- REST-based authoritative recovery
- Deterministic ordering and replay logic

---

# Problem Statement

The assignment server behaves as an unreliable real-time transport layer:

- WebSocket responses may never arrive
- Connections may terminate unexpectedly
- Failures may be injected intentionally

The client must:

1. Send 30 messages
2. Print responses whenever received
3. Guarantee final ordered monotonic output

This requires the system to tolerate:

- Missing responses
- Connection failures
- Inconsistent real-time delivery

while still reconstructing a correct final stream.

---

# Design Goals

The client was designed with the following principles:

- Real-time processing using WebSocket
- Deterministic ordered output
- Gap detection and recovery
- Automatic reconnection
- Duplicate protection(Idempotency)

---

# Tech Stack

| Component | Choice |
|---|---|
| Language | Go |
| WebSocket Library | Gorilla WebSocket |
| Logging | Uber Zap |
| REST Client | net/http |
| Configuration | JSON |
| Concurrency Model | Goroutines |

---

# Why Go

This assignment is fundamentally a concurrency and networking problem.

Go provides:

- Lightweight concurrency using goroutines
- Strong networking primitives
- Simple synchronization models
- Excellent WebSocket support
- Predictable runtime behavior
- Low operational complexity

## Comparison With Alternatives

| Stack | Reason Not Chosen |
|---|---|
| Node.js | Single-threaded event loop makes ordered recovery harder to reason about |
| Python | Weaker concurrency model for networking-heavy systems |
| Java | Excessive boilerplate for a relatively small system |
| Rust | Excellent performance, but unnecessary implementation complexity for this scope |

Go provides the best balance between:

- Reliability
- Readability
- Concurrency handling
- Development speed

---

# High-Level Architecture

```text
                         ┌────────────────────────┐
                         │   Nura Assignment      │
                         │        Server          │
                         └──────────┬─────────────┘
                                    │
                   ┌────────────────┴────────────────┐
                   │                                 │
            WebSocket Stream                 REST Recovery API
                   │                                 │
                   ▼                                 ▼

        ┌──────────────────┐            ┌────────────────────┐
        │ Receiver         │            │ Recovery Engine    │
        │ Goroutine        │            │ (/messages API)    │
        └────────┬─────────┘            └─────────┬──────────┘
                 │                                │
                 └──────────────┬─────────────────┘
                                │
                                ▼

                    ┌──────────────────────┐
                    │ MessageOrderManager  │
                    │                      │
                    │ - expectedCounter    │
                    │ - pendingMessages    │
                    │ - printedHistory     │
                    └──────────┬───────────┘
                               │
                               ▼

                    Ordered Monotonic Output
```

---

# Core Architecture

The system separates the problem into two independent layers.

## 1. Real-Time Delivery Layer

Handled by:

- WebSocket receiver goroutine

### Responsibilities

- Receive live WebSocket echoes
- Detect gaps
- Trigger recovery
- Reconnect on failure

### Characteristics

This layer is intentionally treated as:

- Fast
- Low latency
- Unreliable

---

## 2. Authoritative Recovery Layer

Handled through:

- `/messages` REST endpoint

### Responsibilities

- Recover missing counters
- Rebuild ordered stream
- Reconcile uncertain delivery states

### Characteristics

This layer is treated as:

- Slower
- Authoritative
- Reliable

---

# Directory Structure

```text
nura-assignment/
│
├── config/
│   └── config.json
│
├── config/
│   └── config.yaml
│
├── controller/
│   └── processor.go
│   └── synchronizer.go
│   └── validator.go
│
├── gateway/
│   └── gateway.go
│
├── logger/
│   └── dry_run.log
│
├── models/
│   └── models.go
│
├── main.go
│
├── go.mod
├── go.sum
│
└── README.md
```

---

# Ordering Strategy

The system maintains:

```go
expectedCounter
```

This represents:

> The next valid counter expected in sequence.

### Example

```text
Already printed: 1 2 3
expectedCounter = 4
```

---

# Gap Detection

Suppose the client receives:

```text
7
```

while:

```text
expectedCounter = 4
```

This implies:

```text
4, 5, 6 are missing
```

The system then:

1. Stores `7` temporarily
2. Triggers recovery
3. Fetches authoritative history
4. Reconstructs ordered output

---

# Pending Queue

Future messages are temporarily stored in:

```go
pendingMessages map[int]ServerMessage
```

This allows the system to:

- Preserve future messages
- Release them later in order

### Example

```text
Expected: 4
Received: 7
```

Queue state:

```text
{7}
```

After recovery reconstructs:

```text
4 5 6
```

the queue automatically drains:

```text
7
```

---

# Recovery Flow

When a gap is detected:

1. Client calls:

```http
GET /messages
```

2. Server returns authoritative ordered history
3. Client replays history sequentially
4. Missing counters are reconstructed
5. Buffered future messages are drained automatically

---

# Duplicate Protection

The client maintains:

```go
printedHistory map[int]bool
```

This prevents:

- Duplicate printing
- Duplicate recovery replay
- Repeated queue drains

---

# Concurrency Model

The application uses two concurrent execution paths.

## Main Goroutine

Responsible for:

- Sending messages
- Reconnect handling
- Lifecycle management

---

## Receiver Goroutine

Responsible for:

- Reading WebSocket messages
- Gap detection
- Triggering recovery

---

# Why Recovery Exists

A successful WebSocket write does **not** guarantee:

- Echo delivery
- Connection stability

The server may:

- Process the message successfully
- Persist it internally
- Terminate the WebSocket before echoing

Therefore:

- WebSocket is treated as best-effort
- `/messages` becomes the authoritative source of truth

---

# Failure Handling

| Failure Scenario | Recovery Strategy |
|---|---|
| Missing WebSocket echo | REST recovery |
| Out-of-order delivery | Pending queue |
| WebSocket disconnect | Reconnect |
| Duplicate replay | `printedHistory` |
| Partial delivery | Final reconciliation |

---

# Final Reconciliation

At shutdown, the client performs one final recovery pass.

This handles the edge case where:

- The server processed messages successfully
- Final WebSocket echoes never arrived

Without final reconciliation:

- The last few counters may remain missing

---

# Logging

The system uses structured logs for traceability.

| Source | Meaning |
|---|---|
| `recieved normally thorough websocket echo` | Live WebSocket receive |
| `recovered because a gap had occured and the program had to fetch the full history` | Recovery replay |
| `recovered from the pending queue` | Pending queue release |

This makes it possible to trace:

> How every counter entered the final ordered stream.

---

# Key Engineering Decisions

## Why WebSocket + REST Hybrid

### WebSocket Provides

- Low latency
- Streaming updates

### REST Provides

- Deterministic recovery
- Authoritative state

Using both enables:

- Real-time responsiveness
- Correctness under failures

---

## Why Ordered Reconstruction Instead of Immediate Printing

Immediate printing would violate:

- Monotonic ordering guarantees

The ordering engine prioritizes:

1. Correctness
2. Real-time delivery

---

# Conclusion

This implementation treats WebSocket delivery as an unreliable transport and builds a deterministic recovery layer on top of it.

The final system guarantees:

- Complete message reconstruction
- Monotonic ordered output
- Resilience under injected failures
- Deterministic recovery behavior

The architecture intentionally separates:

- Transport reliability
- Application correctness