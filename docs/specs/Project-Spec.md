# Demo Project Specification

Demonstration project showing how to compose `DuneNetworking` and `DuneNetworkingApplicationInfrastructure` components into a working server with a full 5-thread pipeline, custom packet handling, and optional encryption.

---

## Table of Contents

1. [Overview](#1-overview)
2. [Design Principles](#2-design-principles)
3. [Project Structure](#3-project-structure)
4. [Server-Side: Five-Thread Pipeline](#4-server-side-five-thread-pipeline)
5. [Client-Side](#5-client-side)
6. [Thread Safety](#6-thread-safety)

---

## 1. Overview

The demo project demonstrates a complete server implementation using infrastructure components (`PeerServer`, `DunePeerManager`, `DuneSessionManager`) composed with a custom 5-thread pipeline. It mirrors `DuneServer`'s architecture but exposes the full pipeline for educational purposes and end-to-end testing.

---

## 2. Design Principles

1. **Mirror the infrastructure.** The demo server's pipeline structure mirrors `DuneServerPipeline` so that bugs found in the demo apply to the infrastructure.

2. **Callbacks are fire-and-forget.** SAEA callbacks signal the appropriate pipeline thread via a lightweight channel write and return immediately. They never do business work, block, hold locks, or call back into application processing logic.

3. **Single-flight semantics per connection.** Only one send and one receive operation may be in-flight per connection at any time. Enforced via `volatile` arm flags.

4. **Segment ownership is explicit.** A segment rented by one thread is owned by that thread until explicitly released or transferred via a channel.

---

## 3. Project Structure

```
DuneNetworkingApplicationDemo/
├── src/
│   ├── DemoPackets/        Packet definitions (Ping, Pong, Echo, Login, Session, Broadcast)
│   ├── DemoServer/         Server with 5-thread pipeline
│   └── DemoClient/         Client demo application
├── tests/
│   └── DemoTests/          Integration and stress tests
└── docs/
    └── specs/              This file
```

**Dependencies:**

| Project | References |
|---------|-----------|
| `DemoPackets` | `DunePresentation` (external) |
| `DemoServer` | `DunePresentation` + `DuneApplication` + `DuneServer` |
| `DemoClient` | `DunePresentation` + `DuneApplication` + `DuneClient` |

---

## 4. Server-Side: Five-Thread Pipeline

The server runs five concurrent tasks, each dedicated to a single stage of the network pipeline. Data flows unidirectionally through `Channel<T>` instances.

```
┌────────────────────────────────────────────────────────────────┐
│              DemoServer (5-Thread Pipeline)                    │
│                                                                │
│  ┌──────────┐    ┌───────────┐   ┌───────────┐               │
│  │Connection│    │ Receiving │──▶│Serial &   │               │
│  │ Thread   │    │  Thread   │   │ Crypto    │               │
│  └──────────┘    └───────────┘   └───────────┘               │
│                        │                  │                   │
│  ┌──────────┐<─────────┼──────────────────┼─── ┌───────────┐ │
│  │  Send    │          │                  │───▶│Processing │ │
│  │ Thread   │          │                  │    │  Thread   │ │
│  └──────────┘          │                  │    └───────────┘ │
│                        │                  │                   │
│  Channels:                                                     │
│  1. DeserializeChannel:  (PeerId, Segment)                     │
│  2. ProcessChannel:      (PeerId, IPacket)                     │
│  3. SerializeChannel:    (PeerId, IPacket)                     │
│  4. SendChannel:         (PeerId, Segment, PacketSize)         │
└────────────────────────────────────────────────────────────────┘
```

**Data flow (inbound):**
Network → Connection → Receiving → DeserializeChannel → Serialization/Crypto → ProcessChannel → Processing → SerializeChannel → Serialization/Crypto → SendChannel → Send → Network

**Data flow (outbound):**
Processing → SerializeChannel → Serialization/Crypto → SendChannel → Send → Network

### SAEA Signal Pattern

SAEA (SocketAsyncEventArgs) callbacks never do business work. They fire on thread pool threads and perform lightweight signaling:

- **Receive completed:** SAEA callback writes `(peerId, segment)` directly to `DeserializeChannel` and clears the receive-arm flag. This is the same pattern as all other pipeline stages — the producer writes directly to the next stage's channel.
- **Receive failed:** SAEA callback clears the receive-arm flag so the Receiving thread can re-arm.
- **Send completed:** The Transport layer releases the segment (the segment was rented by the Transport for this send). The SAEA callback clears the send-arm flag.
- **Send failed:** SAEA callback releases the segment and clears the send-arm flag.
- **Accept completed:** SAEA callback fires `OnPeerConnected`, which wraps the peer, adds it to the peer manager, and wires callbacks. The Connection thread re-arms the next accept via a semaphore gate.

### Per-Thread Responsibility

| Thread | Name | What It Does |
|--------|------|--------------|
| 0 | Connection | Semaphore-gated accept loop; arms `AcceptConnection()` and waits for callback release |
| 1 | Receiving | Polls peers @ 50ms, arms `ReceiveAsync()` on unarmed peers via `Task.Run` |
| 2 | Serialization & Crypto | Waits on both deserialize and serialize channels; decrypts/deserializes inbound (releasing receive segment), serializes/encrypts outbound |
| 3 | Processing | Type dispatch (Ping, Echo, Login, Session, Broadcast); enqueues responses to `SerializeChannel` |
| 4 | Send | Transmits serialized packets via `Task.Run`; segment released by Transport on success, by callback on failure |

### Shutdown

Cancellation token triggers all thread loops. Channels are completed to unblock waiting threads. Peers are disposed and infrastructure components cleaned up.

---

## 5. Client-Side

`DemoClient` demonstrates a simple client that connects to `DemoServer`, sends ping requests, and displays pong responses. Uses `DuneClient` for connection management.

---

## 6. Thread Safety

| Component | Mechanism | Guarantee |
|-----------|-----------|-----------|
| Peer states | `ConcurrentDictionary` | Thread-safe for add/remove/lookup |
| `PeerState` arm flags | `volatile bool` | Thread-safe flag read/write |
| Pipeline inter-thread | `Channel<T>` | No shared mutable state between threads |
| Transport single-flight | `Interlocked.CompareExchange` | One send/receive per connection |
| Metrics | `Interlocked` / `Volatile` | Lock-free counters |