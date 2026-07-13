# Full Code Review Report

**Date:** 2026-07-13  **Branch:** dev  **Scope:** All layers — DuneNetworking, DuneNetworkingApplicationInfrastructure, Demo

Covers: threading model correctness, layer hierarchy integrity, code quality. Efficiency concerns explicitly excluded per request.

---

## Real Problems

### P1 — Event Handler Leak on Every Connection (Memory Leak)

**File:** `src/DemoServer/src/DemoServer.cs:183-192`

`DemoServer.OnPeerConnected` wires `OnPacketSent` and `OnPacketSendFailed` handlers onto `Transport` per-peer, but never unwires them:

```csharp
managedPeer.Peer.Connection.Transport.OnPacketSent += (t) =>
{
    Interlocked.Increment(ref _packetsSent);
};
managedPeer.Peer.Connection.Transport.OnPacketSendFailed += (t, seg, error) =>
{
    Interlocked.Increment(ref _errors);
    Log("Send failed [" + peerId + "]: " + error);
};
```

Two closures are attached to long-lived `Transport` multicast events and never removed. Every connection adds two more handlers. Over thousands of connections, the Transport's event delegate list grows without bound, and the closures (capturing `peerId`, `managedPeer`) prevent GC of per-peer state even after disconnect.

**Impact:** Unbounded memory growth over connection churn. The lambdas capture `peerId` and `managedPeer` by reference, keeping per-peer state alive for the lifetime of the Transport.

**Fix:** Unwire in `OnPeerDisconnected`, or use a keyed approach (store handlers in `DuneManagedPeer.Metadata` keyed by peer so they can be looked up on disconnect). Alternatively, move metrics into the pipeline (DuneServerPipeline already has `ErrorCount`) and remove the per-peer handlers entirely.

---

### P2 — `SingleWriter = true` on a Multi-Writer Channel (Correctness Risk)

**File:** `DuneServer/src/DuneServerPipeline.cs:100`

The deserialize channel is declared with `SingleWriter = true`:

```csharp
_deserializeChannel = Channel.CreateUnbounded<...>(new UnboundedChannelOptions() {
    SingleReader = true, SingleWriter = true });
```

In practice, `EnqueueDeserialize()` is called from **SAEA callbacks on thread-pool threads** — one per peer. With N concurrent peers, N distinct threads write to this channel simultaneously. `SingleWriter = true` tells the channel to use `SingleWriterChannelWriter` which assumes a single writer and performs no synchronization on writes. With multiple writers, the internal queue state can be corrupted.

**Impact:** Data corruption risk. .NET's `SingleWriterChannelWriter` has no defensive locking — it assumes a single writer and uses non-thread-safe field writes for the queue head pointer. Concurrent writes from multiple SAEA callbacks can corrupt the internal queue state, causing lost items, exceptions, or silent data loss. This is not a performance issue — it is a correctness bug.

**Fix:** Change `SingleWriter = false` on `_deserializeChannel` only. The other three channels are genuinely single-writer: `_processChannel` is written only from `ProcessInbound` (serialization thread), `_serializeChannel` is written only from `ProcessPacket`/`EnqueueSerialize` (processing thread), and `_sendChannel` is written only from `ProcessOutbound`/`ProcessSend` (send thread).

---

### P3 — SerializationThreadLoop Tight-Spin on Shutdown

**File:** `DuneServer/src/DuneServerPipeline.cs:327-372`

The serialization thread uses `WaitToReadAsync().AsTask()` on both deserialize and serialize channels, stored as task-local variables:

```csharp
var inboundTask = deserializeReader.WaitToReadAsync(token).AsTask();
var outboundTask = serializeReader.WaitToReadAsync(token).AsTask();

var completed = Task.WhenAny(inboundTask, outboundTask).GetAwaiter().GetResult();

if (completed == inboundTask && inboundTask.Result) { ... }
if (completed == outboundTask && outboundTask.Result) { ... }
```

When channels are completed (via `StopAsync()`), `WaitToReadAsync` completes with `false`. The task is cached — `inboundTask.Result` stays `false` forever. `Task.WhenAny` immediately returns the already-completed task. The `while` loop spins at full CPU consuming no data and making no progress, iterating only until the cancellation token is noticed at the top of the loop.

**Impact:** Brief CPU spike during shutdown. With `_shutdownCts.Cancel()` called before channel completion in `StopAsync()`, the spin lasts a few microseconds before the `while (!token.IsCancellationRequested)` guard fires. Harmless in practice but wasteful.

**Fix:** After `Task.WhenAny` returns a completed task, check `!inboundTask.Result` and swap to a fresh `WaitToReadAsync()` call instead of reusing the stale task:

```csharp
if (completed == inboundTask)
{
    if (inboundTask.Result)
    {
        while (deserializeReader.TryRead(out var item)) ProcessInbound(...);
    }
    else
    {
        // Channel completed or no data — get a fresh wait
        inboundTask = deserializeReader.WaitToReadAsync(token).AsTask();
    }
}
```

---

## Code Smells & Optimizations

### S1 — Inconsistent Serialization Across DemoPackets

**Files:** `src/DemoPackets/src/TestPackets.cs` vs `src/DemoPackets/src/LoginPackets.cs`, `src/DemoPackets/src/SessionPackets.cs`

`PingRequest` and `PongResponse` serialize text as raw UTF-8 with no length delimiter:

```csharp
// PingRequest.WriteFieldsToBuffer
var bytes = Encoding.UTF8.GetBytes(Text);
bytes.CopyTo(buffer.Slice(offset));
bytesWritten = offset + bytes.Length;
```

`LoginRequest`, `LoginResponse`, `SessionCommand`, and `BroadcastMessage` use `PacketSerializationHelpers.WriteString()` which writes a 1-byte length prefix:

```csharp
// LoginRequest.WriteFieldsToBuffer
offset += PacketSerializationHelpers.WriteString(buffer.Slice(offset), Username);
```

This is **functional** — Ping/Pong are single-field packets where the entire remaining payload is the text. There is no ambiguity. But it is a **maintenance hazard**: adding a second field to PingRequest would break deserialization because there's no way to know where the text ends and the new field begins.

**Recommendation:** Standardize all packet types to use `PacketSerializationHelpers.WriteString()` for string fields, even single-field packets. The 1-byte overhead is negligible; the safety gain is significant.

---

### S2 — `FindByPredicate` O(N) Where `GetPeer` O(1) Exists

**Files:** `DuneServer/src/DuneSessionManager.cs`, `DuneServer/src/DuneServerPipeline.cs`

Multiple locations call `FindByPredicate(p => p.PeerId == peerId)` to look up peers when `GetPeer(peerId)` is available and does a direct dictionary lookup:

- `DuneSessionManager.AddPeerToSession()` — calls `FindByPredicate` to resolve peer from ID
- `DuneSessionManager.RemovePeerFromSession()` — same
- `DuneSessionManager.MovePeer()` — same
- `DuneServerPipeline.ProcessInbound()` — same
- `DuneServerPipeline.ProcessOutbound()` — same
- `DuneServerPipeline.ProcessSend()` — same

`DunePeerManager` exposes both `GetPeer(Guid)` (O(1) dictionary lookup) and `FindByPredicate(Predicate<IManagedPeer>)` (O(N) scan). The pipeline code uses `FindByPredicate` because `_peerManager` is typed as `DunePeerManager` but the calls could use `GetPeer` directly.

**Impact:** One O(N) scan per packet received and per packet sent. Negligible at low peer counts, measurable at scale.

**Recommendation:** Use `GetPeer(peerId)` everywhere a lookup by ID is needed. Reserve `FindByPredicate` for queries that can't be expressed as an ID lookup.

---

### S3 — `GetSessionForPeer` O(S × P) Scan

**File:** `DuneServer/src/DuneSessionManager.cs:120-128`

```csharp
public ISession? GetSessionForPeer(Guid peerId)
{
    foreach (var session in _sessions.Values)
        if (((DuneSession)session).ContainsPeer(peerId)) return session;
    return null;
}
```

Iterates every session and checks that session's internal peer dictionary. For S sessions with P peers each, this is O(S). The `ContainsPeer` call inside is O(1) (ConcurrentDictionary.ContainsKey), but the outer loop scans all sessions.

**Impact:** Called from `DemoServer.HandlePacket` for every `BroadcastMessage` and every `SessionCommand` that needs session context. At small scale, invisible. At 100+ sessions, measurable.

**Recommendation:** Maintain a reverse `ConcurrentDictionary<Guid, Guid>` (peerId → sessionId) in `DuneSessionManager`, updated on `AddPeerToSession`/`RemovePeerFromSession`/`MovePeer`. Makes `GetSessionForPeer` O(1).

---

### S4 — Empty `OnServerAcceptFailed` Handler (Dead Code)

**File:** `DuneServer/src/DuneServer.cs:104-107`

```csharp
private void OnServerAcceptFailed(SocketError error)
{
    // OnAcceptFailed is a passthrough event - fire through the underlying PeerServer event directly
}
```

The comment says "passthrough" but the method body is empty — it doesn't pass anything through. The event subscription is wired in the constructor (`_peerServer.OnAcceptFailed += OnServerAcceptFailed`) so the delegate is invoked on every accept failure, executing nothing.

**Recommendation:** Either remove the subscription entirely or expose a protected virtual method / event for derived classes to handle accept failures.

---

### S5 — Per-Send Closure Allocation

**File:** `DuneServer/src/DuneServerPipeline.cs:635-667`

`ProcessSend` creates new `Action<ITransport>` and `Action<ITransport, Segment, TransportError>` closures for every individual send operation:

```csharp
onSent = (t) => { transport.OnPacketSent -= onSent; ... };
onSendFailed = (t, seg, error) => { transport.OnPacketSendFailed -= onSendFailed; seg.Release(); };
transport.OnPacketSent += onSent;
transport.OnPacketSendFailed += onSendFailed;
```

Each send allocates two delegate instances that live until the send completes. Under high throughput, this generates significant GC pressure.

**Recommendation:** Use a single long-lived handler on the Transport that routes to per-peer state (e.g., store the pending segment in a `ConcurrentDictionary<ITransport, Segment>` keyed by transport, or use the Transport's built-in segment tracking — `currentSendingSegment` is already captured by Transport internally). Alternatively, leverage `Transport.OnPacketSent` / `OnPacketSendFailed` as-is without per-send wiring, since Transport already tracks which segment is in-flight.

---

### S6 — `DemoClientDemo` Send Timer vs Session Timer Lock Contention

**File:** `src/DemoClient/src/DuneClientDemo.cs:137-142, 162-165, 171-227, 312-339`

`_sendTimer` fires every 10s calling `SendPing()` which acquires `_sendLock`. `_sessionTimer` fires every 10s calling `RunSessionCommands()` which also acquires `_sendLock`. Both timers run on thread-pool threads. If they fire within the same tick window, `RunSessionCommands` (which sends 7 correlated requests synchronously) blocks `SendPing` for the entire duration. More importantly, both timers use the same interval (10000ms) and similar initial delays (3s vs 8s) — they will drift into alignment over time.

**Recommendation:** Use different intervals or a single coordinated timer to avoid lock contention. Or remove the `_sendLock` entirely — `RequestCorrelator.SendRequest` is already thread-safe via `ConcurrentDictionary`.

---

### S7 — Client `ReceiveLoop` Blocks on Synchronous Completions

**File:** `DuneClient/src/DuneClientPipeline.cs:70-90`

The client pipeline's receive loop calls `ReceiveAsync()` directly on the loop thread:

```csharp
if (peer.IsConnected && !peer.Connection.Transport.ReceiveArmed)
    peer.Connection.Transport.ReceiveAsync();
```

The server pipeline wraps the same call in `Task.Run()`. Without `Task.Run`, if `IssueReceive()` inside `ReceiveAsync()` processes synchronous completions (fast local connections), the receive loop thread is blocked doing I/O processing instead of polling. For a single-connection client this is fine — the loop only manages one peer. But it deviates from the established pattern in the server pipeline.

**Recommendation:** Wrap in `Task.Run()` for consistency with the server pattern, or document the intentional difference.

---

## Thread Safety Checklist (Pass/Fail)

| Checkpoint | Status | Notes |
|------------|--------|-------|
| Transport single-flight send/receive | ✅ | `Interlocked.CompareExchange` on `_sendInFlight` / `_receiveInFlight` |
| Transport SAEA callbacks are signal-only | ✅ | Flag clear → release → event fire, no business logic |
| Transport dispose race safety | ✅ | Segment captured before flag cleared, memory barrier |
| Connection disconnect single-flight | ✅ | `disconnectingState` guard |
| Peer serialization segment ownership | ✅ | `ISegmentManager.Serialize` reserves → writes → hands off |
| Peer deserialization segment release | ✅ | `ISegmentManager.Deserialize` always releases, even on error |
| Pipeline inter-thread via channels | ✅ | No shared mutable state between threads |
| PeerManager thread-safe collection | ✅ | `ConcurrentDictionary` |
| SessionManager thread-safe collections | ✅ | `ConcurrentDictionary` for sessions and per-session peers |
| Metrics via `Interlocked` / `Volatile` | ✅ | All counters use lock-free primitives |
| DuneClientPipeline receive arm check | ✅ | Reads `Transport.ReceiveArmed` (volatile through `_receiveInFlight`) |
| RequestCorrelator thread safety | ✅ | `ConcurrentDictionary` for pending entries |
| `ReconnectPolicy` exponential backoff | ✅ | `Math.Pow` with `Math.Min` cap |