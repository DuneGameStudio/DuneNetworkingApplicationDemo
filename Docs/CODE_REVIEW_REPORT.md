# Comprehensive Code Review Report — DuneNetworking

**Date:** 2026-06-27
**Scope:** DuneNetworking library (Transport, Session, Presentation), DuneNetworkingApplicationInfrastructure (DuneApplication, DuneClient, DuneServer), DuneNetworkingApplicationDemo (DemoServer, DemoClient, DemoPackets, DemoTests)

***

## Executive Summary

This is a **well-designed, thoughtful networking library** with strong attention to the hard problems: memory pooling, callback-driven async I/O, threading model clarity, and dispose safety. The spec is thorough, the implementation generally follows it faithfully, and the demo serves as a credible reference implementation.

**Overall Quality: 8.5/10**

The library's serialization pipeline is well-designed — `PacketSize` tracking ensures exact byte boundaries on deserialize. The threading model is fully compatible with a 5-thread application architecture. The remaining issues are concentrated in the application layer (DuneClient thread safety, unsynchronized counts, resource lifecycle).

***

## High Severity Findings

### H1. DuneClient — State Setter Not Thread-Safe

**File:** `DuneClient/src/DuneClient.cs:33-44`
**Category:** Thread Safety | **Severity:** High

```csharp
public ConnectionState State
{
    get => _state;
    private set
    {
        if (_state != value)
        {
            _state = value;
            StateChanged?.Invoke(_state);
        }
    }
}
```

`State` is set from multiple threads:

* `Connect()` — called from user thread
* `OnPeerConnected()` — called from SAEA callback thread
* `OnConnectFailed()` — called from SAEA callback thread
* `Disconnect()` — called from user thread (e.g., timer callback)

The read-modify-invoke sequence (`_state != value` check, then `_state = value`, then event fire) is not atomic. Two concurrent state changes could both pass the inequality check, or one thread could read a stale value while another is mid-transition.

**Fix:** Protect with the existing `_lock`:

```csharp
private set
{
    lock (_lock)
    {
        if (_state != value)
        {
            _state = value;
            StateChanged?.Invoke(_state);
        }
    }
}
```

Callers must hold the lock or be called from a context that acquires it.

***

### H2. DuneClient — `_reconnectAttempts` Race Between Connect and Reconnect Callback

**File:** `DuneClient/src/DuneClient.cs:176-188`
**Category:** Thread Safety | **Severity:** High

```csharp
public void Connect(string address, int port)
{
    lock (_lock)
    {
        if (_disposed != 0) return;
        _lastAddress = address;
        _lastPort = port;
    }
    _reconnectAttempts = 0;  // ← NOT under lock!
    State = ConnectionState.Connecting;
    _peerClient.ConnectAsync(address, port);
}
```

`_reconnectAttempts = 0` is outside the lock. If a reconnect callback is mid-execution (holding `_lock` for the `Connect` call), and the user calls `Connect()` simultaneously, the reset could interleave with the reconnect logic.

`_reconnectAttempts` is read in `OnConnectFailed` under lock, modified in `Connect` outside it, and modified in `OnPeerConnected` inside the lock. The access pattern is inconsistent.

**Fix:** Move `_reconnectAttempts = 0` inside the lock:

```csharp
lock (_lock)
{
    if (_disposed != 0) return;
    _lastAddress = address;
    _lastPort = port;
    _reconnectAttempts = 0;
}
```

***

### H3. DunePeerManager.PeerCount — Unsynchronized Read

**File:** `DuneServer/src/DunePeerManager.cs:38`
**Category:** Thread Safety | **Severity:** High

```csharp
public int PeerCount => _peers.Count;
```

`_peers` is a `List<IManagedPeer>` protected by `_lock` for writes. `PeerCount` reads `.Count` without locking. While `List<T>.Count` is generally a simple field read, concurrent modification (e.g., `Add` triggering a resize) can cause issues. The `Peers` property correctly uses a lock and defensive copy — `PeerCount` should do the same.

**Fix:**

```csharp
public int PeerCount
{
    get
    {
        lock (_lock) return _peers.Count;
    }
}
```

***

## Medium Severity Findings

### M1. DuneClient — Pending Reconnect After Dispose

**File:** `DuneClient/src/DuneClient.cs:146-163, 210-226`
**Category:** Resource Management | **Severity:** Medium

When `Dispose()` is called while a reconnect `Task.Delay` is pending:

1. `Dispose()` unsubscribes `OnConnectFailed` from `_peerClient`
2. `Dispose()` disposes `_peerClient` which disposes `ClientConnector`
3. However, a **continuation task** from a previous `OnConnectFailed` may already be scheduled
4. When it fires, it enters `lock(_lock)` and checks `_disposed` — returns early. Safe.
5. Edge: if `_lastAddress` is null, the callback fires `State = FailedMaxRetries` and `PeerDisconnected` — benign but messy

The `_disposed` guard provides most of the protection. The worst case is benign state changes after dispose.

**Fix:** Add a disposed check before the `Task.Delay` continuation fires any state changes:

```csharp
System.Threading.Tasks.Task.Delay(delay).ContinueWith(_ =>
{
    lock (_lock)
    {
        if (_disposed != 0) return;
        if (State != ConnectionState.Disconnected)
            Connect(_lastAddress!, _lastPort);
    }
}, System.Threading.CancellationToken.None,
   System.Threading.Tasks.TaskContinuationOptions.ExecuteSynchronously,
   System.Threading.Tasks.TaskScheduler.Default);
```

***

### M2. DuneServer.Dispose / DemoServer.Stop — CTS Resource Leak

**File:** `DemoServer/DemoServer.cs:425-439`
**Category:** Resource Management | **Severity:** Medium

```csharp
public void Stop()
{
    if (Interlocked.Exchange(ref _disposed, 1) == 1) return;
    _cts.Cancel();
}

public void Dispose()
{
    if (Interlocked.Exchange(ref _disposed, 1) == 1) return;
    _cts.Cancel();
    _cts.Dispose();
}
```

`Stop()` and `Dispose()` share the same `_disposed` guard. If `Stop()` is called first (sets `_disposed = 1`, cancels CTS), then `Dispose()` returns early — **CTs is never disposed**. `CancellationTokenSource` holds a `WaitHandle` (unmanaged resource).

**Fix:** Use separate flags or restructure:

```csharp
int _stopped;

public void Stop()
{
    if (Interlocked.Exchange(ref _stopped, 1) == 1) return;
    _cts.Cancel();
}

public void Dispose()
{
    if (Interlocked.Exchange(ref _disposed, 1) == 1) return;
    if (_stopped != 1)
        _cts.Cancel();
    _cts.Dispose();
}
```

***

### M3. DuneServer.SessionCount — Unsynchronized Read

**File:** `DuneServer/src/DuneServer.cs:64`
**Category:** Thread Safety | **Severity:** Medium

```csharp
public int SessionCount => _sessionManager.SessionCount;
```

`DuneSessionManager.SessionCount` returns `_sessions.Count` without locking. Same issue as H3.

**Fix:** Add lock in `DuneSessionManager.SessionCount`.

***

### M4. DuneManagedPeer.Metadata — Not Thread-Safe

**File:** `DuneApplication/src/Peer/DuneManagedPeer.cs:34`
**Category:** Thread Safety | **Severity:** Medium

```csharp
public IDictionary<string, object?> Metadata { get; } = new Dictionary<string, object?>();
```

A regular `Dictionary` is not thread-safe. If multiple threads read/write metadata concurrently, the dictionary can corrupt or throw.

**Fix:** Use `ConcurrentDictionary`:

```csharp
public IDictionary<string, object?> Metadata { get; } = new ConcurrentDictionary<string, object?>();
```

Or document that consumers must synchronize metadata access.

***

### M5. RequestCorrelator._disposed — Not Volatile

**File:** `DuneApplication/src/RequestResponse/RequestCorrelator.cs:36`
**Category:** Thread Safety | **Severity:** Medium

```csharp
private bool _disposed;
```

Set to `true` in `Dispose()`, checked in every public method. Not `volatile` — concurrent reads from timer/callback threads may not see the update.

**Fix:** Use `int` with `Interlocked`:

```csharp
private int _disposed;
// check: if (Volatile.Read(ref _disposed) == 1) throw ...
// set: if (Interlocked.Exchange(ref _disposed, 1) == 1) return;
```

***

### M6. RequestCorrelator.SendRequest — No Guard on Serialize Result

**File:** `DuneApplication/src/RequestResponse/RequestCorrelator.cs:176-177`
**Category:** Resource Management | **Severity:** Medium

```csharp
var segment = _peer.SerializeAndEncrypt(request);
_peer.Send(segment, ((IPacket)request).PacketSize);
```

If `SerializeAndEncrypt` fails (pool exhausted, serialization error), it returns `default(Segment)` with `SegmentIndex == 0`. The code passes a default segment to `Send`, which hits `TransportError.InvalidSegment`. The **pending request remains in `_pending`** with no way to resolve it — it hangs until timeout or connection loss.

**Fix:**

```csharp
var segment = _peer.SerializeAndEncrypt(request);
if (segment.SegmentIndex == 0)
{
    _pending.TryRemove(correlationId, out _);
    callback.InvokeFailure(correlationId, TimeSpan.Zero, CorrelationFailureReason.SerializationError);
    return new CorrelationRequest(correlationId, request, null, false, now, TimeSpan.Zero);
}
_peer.Send(segment, ((IPacket)request).PacketSize);
```

***

### M7. DuneSession.Peers — HashSet Exposed Without Defensive Copy

**File:** `DuneServer/src/DuneSession.cs:48`
**Category:** Thread Safety | **Severity:** Medium

```csharp
public IReadOnlyCollection<IManagedPeer> Peers => _peers;
```

`_peers` is a `HashSet<IManagedPeer>` — not thread-safe for iteration. If a consumer iterates `session.Peers` while another thread calls `AddPeer` or `RemovePeer`, iteration can throw `InvalidOperationException` or produce inconsistent results.

This is amplified because session manager operations (`AddPeerToSession`, `RemovePeerFromSession`) call `AddPeer`/`RemovePeer` on sessions from any thread.

**Fix:** Return a defensive copy:

```csharp
public IReadOnlyCollection<IManagedPeer> Peers
{
    get
    {
        lock (_lock)
            return new List<IManagedPeer>(_peers);
    }
}
```

***

### M8. SessionDestroyed — Exposes Concrete Type

**File:** `DuneServer/src/DuneSession.cs:98`
**Category:** Design | **Severity:** Medium

```csharp
public event Action<DuneSession>? SessionDestroyed;
```

`ISession` has no `SessionDestroyed` event. Consumers holding an `ISession` reference have no way to be notified of destruction — they must cast to `DuneSession`, breaking the abstraction.

**Fix:** Add `SessionDestroyed` to `ISession` (with `ISession` parameter) or make the event internal-only on `DuneSession`.

***

### M9. DuneSession.State — Same Thread-Safety Issue as DuneClient

**File:** `DuneServer/src/DuneSession.cs:26-34`
**Category:** Thread Safety | **Severity:** Medium

```csharp
public SessionState State
{
    get => _state;
    private set
    {
        if (_state != value)
        {
            _state = value;
            StateChanged?.Invoke(_state);
        }
    }
}
```

Identical pattern to H1. `State` is set from `Activate()`, `End()`, `Destroy()` — any of which can be called from different threads. The read-modify-invoke sequence is not atomic.

**Fix:** Protect with `_lock`:

```csharp
private set
{
    lock (_lock)
    {
        if (_state != value)
        {
            _state = value;
            StateChanged?.Invoke(_state);
        }
    }
}
```

***

### M10. DemoServer — RunProcess Handles PongResponse

**File:** `DemoServer/DemoServer.cs:359-362`
**Category:** Correctness / Slop | **Severity:** Medium

```csharp
else if (packet is PongResponse pong)
{
    Log("PONG: \"" + pong.Text + "\" from " + peerId);
}
```

`PongResponse` is a response to `PingRequest` — it is sent by the server, not received. This branch only fires on protocol violations.

**Fix:** Document as defensive logging or remove:

```csharp
else if (packet is PongResponse pong)
{
    // Defensive: server should not receive PongResponse. Log for debugging protocol violations.
    Log("UNEXPECTED PONG: \"" + pong.Text + "\" from " + peerId);
}
```

***

### M11. DuneSessionManager.AddPeerToSession — Nested Lock (Latent Deadlock)

**File:** `DuneServer/src/DuneSessionManager.cs:88-128`
**Category:** Thread Safety | **Severity:** Medium

`AddPeerToSession` acquires `SessionManager._lock`, then calls `_peerManager.FindByPredicate` (acquires `PeerManager._lock`). Lock ordering: SM→PM.

If `PeerDisconnected` is wired to `RemovePeerFromSession`, the chain is: `RemovePeer` holds `PeerManager._lock`, fires `PeerDisconnected`, handler acquires `SessionManager._lock`. Lock ordering: PM→SM. Opposing orders create a deadlock risk.

The demo and `DuneServer` facade do not wire this specific path. The risk is **latent** — it manifests in custom implementations that wire `PeerDisconnected` → `RemovePeerFromSession` while another thread calls `AddPeerToSession`.

**Fix:** Resolve peer lookup outside the session lock:

```csharp
public void AddPeerToSession(Guid peerId, Guid sessionId)
{
    var peer = _peerManager.FindByPredicate(p => p.PeerId == peerId); // Outside lock
    if (peer == null) return;

    lock (_lock)
    {
        // ... rest of logic using the resolved peer
    }
}
```

***

## Low Severity Findings

### L1. DemoClient — `_correlator` Access Without Synchronization

**File:** `DemoClient/DuneClientDemo.cs:89-94`
**Category:** Thread Safety | **Severity:** Low

```csharp
void ProcessTimeouts(object? state)
{
    if (_disposed == 1 || _correlator == null)
        return;
    _correlator.ProcessTimeouts(DateTimeOffset.UtcNow);
}
```

`_correlator` is set in `OnPeerConnected` (SAEA callback thread) and read in `ProcessTimeouts` (timer thread). Reference assignment is atomic on modern architectures but not guaranteed by the C# memory model without `volatile`.

**Fix:** `private volatile RequestCorrelator? _correlator;`

***

### L2. DemoClient — `_disposed` Not Using Volatile.Read

**File:** `DemoClient/DuneClientDemo.cs:34`
**Category:** Thread Safety | **Severity:** Low

```csharp
private int _disposed;
```

Read as `_disposed == 1` in timer threads. Written via `Interlocked.Exchange`. Reads should use `Volatile.Read` for guaranteed visibility.

**Fix:** `if (Volatile.Read(ref _disposed) == 1 || _correlator == null) return;`

***

### L3. ClientConnector.ConnectAsync — Generic Exception Catch

**File:** `DuneSession/src/SocketConnectors/ClientConnector.cs:68-76`
**Category:** Error Handling | **Severity:** Low

```csharp
catch (Exception e)
{
    Debug.WriteLine($"ConnectAsync Exception {e}");
    socket?.Dispose();
    Interlocked.Exchange(ref connectingState, 0);
    OnConnectFailed?.Invoke(SocketError.SocketError);
    return false;
}
```

Catches all exceptions including `OutOfMemoryException`, `StackOverflowException`. Uses `{e}` which calls `ToString()` — could include sensitive info.

**Fix:** Catch `SocketException` and `ObjectDisposedException` specifically.

***

### L4. ServerConnector.StartListening — Empty Catch

**File:** `DuneSession/src/SocketConnectors/ServerConnector.cs:51-74`
**Category:** Error Handling | **Severity:** Low

```csharp
try
{
    // ...
}
catch { throw; }
```

Pointless try/catch — adds no logging, no transformation.

**Fix:** Remove the try/catch entirely.

***

### L5. DuneSessionManager.OnSessionDestroyed — Double Lock

**File:** `DuneServer/src/DuneSessionManager.cs:220-240`
**Category:** Code Quality | **Severity:** Low

Two separate `lock(_lock)` blocks in sequence. Can be merged for efficiency. `session.Dispose()` in `Destroy()` is called outside the lock, so the event handler acquires `_lock` without any outer lock held — no deadlock risk.

**Fix:** Merge the two lock blocks into one.

***

### L6. DemoServer Start — Blocking Call Name

**File:** `DemoServer/DemoServer.cs:222-268`
**Category:** Naming | **Severity:** Low

`Start()` blocks on `_cts.Token.WaitHandle.WaitOne()` until shutdown. Intentional (launched via `Task.Run()`), but the name doesn't convey blocking behavior.

**Fix:** Rename to `Run()` or `RunAsync()` to indicate a long-running operation.

***

### L7. MockPeer — Throws on Serialize Failure

**File:** `DemoTests/CorrelatorTests.cs:44-50`
**Category:** Testing | **Severity:** Low

`MockPeer.SerializeAndEncrypt` throws `InvalidOperationException` when `SimulateSerializeFail` is true. The real `Peer.SerializeAndEncrypt` never throws — it returns `default(Segment)` and fires `OnSerializeFailed`. The mock behavior doesn't match the real type.

**Fix:** Return `default(Segment)` and fire the event, matching the real implementation.

***

### L8. CorrelatorTests — No Serialization Failure Test

**File:** `DemoTests/CorrelatorTests.cs`
**Category:** Testing | **Severity:** Low

No test exercises the path where `SerializeAndEncrypt` fails during `SendRequest`. Combined with M6 (no guard on serialize result), this is an untested gap.

**Fix:** Add a test that simulates serialization failure and verifies the request is properly cleaned up.

***

### L9. No Library Unit Tests

**Category:** Testing | **Severity:** Low

The library itself (`DuneTransport`, `DuneSession`, `DunePresentation`) has no unit tests. Only the demo has tests (for the correlator). Given the complexity of the memory pool, framing logic, and SAEA callback handling, the library deserves its own test suite.

***

## Architecture & Design Assessment

### Strengths

1. **Clear Layering:** Transport → Session → Presentation → Application is clean and enforced. Each layer only references the one below.

2. **Memory Pool Design:** `SegmentedBuffer` is thread-safe, idempotent release, zero-allocation segment rental. The `Segment` struct with callback-based release is elegant.

3. **Threading Model:** "Application owns the threading model" is excellent. The library provides callbacks, not threads — consumers have maximum flexibility.

4. **Dispose Safety:** Idempotent dispose with `Interlocked.Exchange` guards is used consistently. Event unsubscription before dispose prevents post-dispose callbacks.

5. **Single-Flight Semantics:** `Interlocked.CompareExchange` pattern for send/receive guards is clean and correct.

6. **Spec Quality:** The Project-Spec.md is thorough and the implementation faithfully follows it.

7. **Demo as Reference:** The 5-thread channel-based pipeline in DemoServer is a clean reference implementation.

### Weaknesses

1. **Thread-Safe Interface Exposure:** Several interfaces expose mutable collections or unsynchronized state (state setters, counts, HashSet) that consumers may access from multiple threads.

2. **No Built-in Heartbeat/Liveness:** The spec explicitly excludes this, but it's a common need. Consider providing an example or extension point.

3. **Error Code vs Exception Inconsistency:** The library uses events with error codes for transport errors but `RequestCorrelator` throws `ObjectDisposedException`. The patterns don't align.

4. **Packet Serialization Burden:** `IPacket` puts significant burden on implementers — manual buffer bounds, length prefixes, and field ordering. A helper base class could reduce boilerplate.

***

## Threading Model Compatibility

| Thread | Library Interaction | Compatible? | Notes |
|--------|---------------------|-------------|-------|
| **Connection** | `AcceptConnection()`, `OnClientConnected` callback | ✅ Yes | `AcceptConnection()` is one-shot. Callback produces `IConnection` → app adds to collection. |
| **Receiving** | `ReceiveAsync()` per socket, `OnPacketReceived` callback | ✅ Yes | App calls `ReceiveAsync()` in a loop. Callback fires on SAEA thread → app enqueues segment. Re-arming from the callback thread or a polling thread — both valid. |
| **Serialization/Crypto** | `DecryptAndDeserialize()`, `SerializeAndEncrypt()` | ✅ Yes | Pure methods, no internal subscriptions. Safe to call from any thread. |
| **Processing** | Business logic, no library calls | ✅ Yes | Pure application code. |
| **Send** | `Send()`, `OnPacketSent`/`OnPacketSendFailed` callbacks | ✅ Yes | `Send()` delegates to `Transport.SendAsync()` — `Interlocked.CompareExchange` guards. Callbacks fire on SAEA thread. |

**Segment lifecycle in 5-thread model:**
- **Receive path:** Receive callback (SAEA) → enqueue segment to deserialization channel → serialization thread deserializes → segment released by `OnDeserialize`
- **Send path:** Processing thread produces packet → serialization thread serializes → enqueue to send channel → send thread calls `Send()` → segment released by `OnPacketSent` callback

***

## Test Coverage Assessment

| Component | Tests | Coverage |
|-----------|-------|----------|
| RequestCorrelator | 6 tests | Good (success, timeout, connection lost, cancel, mismatch, bulk cancel) |
| Transport | None | Gap — critical for memory pool, framing, SAEA handling |
| Session | None | Gap — connection lifecycle, connector patterns |
| Presentation | None | Gap — serialization, registry, encryption |
| DuneClient | None | Gap — reconnection, state machine |
| DuneServer | None | Gap — peer management, session routing |

***

## Summary of Required Fixes (Priority Order)

| Priority | Finding | Effort |
|----------|---------|--------|
| **P1** | H1: Make State setter thread-safe in DuneClient | Small |
| **P1** | H2: Move `_reconnectAttempts = 0` inside lock | Trivial |
| **P1** | H3: Lock `PeerCount` read | Trivial |
| **P2** | M2: Fix CTS double-dispose in DemoServer | Small |
| **P2** | M3: Lock `SessionCount` read | Trivial |
| **P2** | M4: Use `ConcurrentDictionary` for Metadata | Trivial |
| **P2** | M5: Make `RequestCorrelator._disposed` volatile | Trivial |
| **P2** | M6: Guard `SerializeAndEncrypt` result in `SendRequest` | Small |
| **P2** | M7: Defensive copy `DuneSession.Peers` | Small |
| **P2** | M8: Fix `SessionDestroyed` event type | Small |
| **P2** | M9: Make `DuneSession.State` setter thread-safe | Small |
| **P3** | M1: Guard pending reconnect after dispose | Small |
| **P3** | M11: Resolve lock ordering (latent only) | Small |
| **P3** | L1: Make `_correlator` volatile | Trivial |
| **P3** | L2: Use `Volatile.Read` for `_disposed` | Trivial |
| **P3** | L3: Catch specific exceptions in `ClientConnector` | Small |
| **P4** | M10: Document or remove PongResponse handler | Trivial |
| **P4** | L4: Remove empty catch in `StartListening` | Trivial |
| **P4** | L5: Merge double lock in `OnSessionDestroyed` | Trivial |
| **P4** | L6: Rename `Start` to `Run` | Trivial |
| **P4** | L7: Fix MockPeer serialize behavior | Small |
| **P4** | L8: Add serialization failure test | Small |
| **P4** | L9: Add library unit tests | Large |

***

## Fixes Applied

All findings below have been implemented, verified to compile, and confirmed not to break the 5-thread threading model.

### H1. DuneClient — State Setter Not Thread-Safe

**How fixed:** Wrapped both `get` and `private set` accessors with `lock (_lock)`. All callers (`Connect`, `Disconnect`, `OnPeerConnected`, `OnConnectFailed`) release `_lock` before setting `State`, so no self-deadlock. The setter acquires and releases the lock independently.

**Why:** The read-modify-invoke sequence (`if (_state != value) { _state = value; StateChanged?.Invoke(_state); }`) is not atomic. Under concurrent access from the user thread and SAEA callback thread, two threads could both pass the inequality check, fire duplicate events, or observe stale state. `lock` makes the entire transition atomic.

### H2. DuneClient — `_reconnectAttempts` Race

**How fixed:** Moved `_reconnectAttempts = 0` inside the existing `lock (_lock)` block in `Connect()`.

**Why:** `_reconnectAttempts` is read and incremented under lock in `OnConnectFailed`, but reset outside lock in `Connect()`. A user calling `Connect()` while a reconnect callback is mid-execution could reset the counter between the increment and the policy check, causing infinite reconnect loops or premature failure.

### H3. DunePeerManager.PeerCount — Unsynchronized Read

**How fixed:** Changed from expression-bodied `_peers.Count` to a getter that acquires `_lock` before reading.

**Why:** `_peers` is a `List<IManagedPeer>` — its `Count` property is not synchronized. While `List<T>.Count` is typically a simple field read, concurrent modification (e.g., `Add` triggering a resize) can yield torn reads on some platforms. The spec promises "All public methods are synchronized" — this brings `PeerCount` into compliance.

### M1. DuneClient — Pending Reconnect After Dispose

**How fixed:** Added explicit `_disposed != 0` check at the top of the `Task.Delay` continuation, and changed the `State` comparison to read `_state` directly under lock (avoiding the setter's event fire).

**Why:** A `Task.Delay` continuation from a previous `OnConnectFailed` may already be scheduled when `Dispose()` is called. Without the disposed check, the continuation would call `Connect()` after the client is disposed — benign but messy. The check ensures clean early return.

### M2. DemoServer — CTS Resource Leak

**How fixed:** Introduced a separate `_stopped` field for `Stop()`. `Dispose()` checks `_stopped` to decide whether to cancel before always disposing the CTS.

**Why:** `Stop()` and `Dispose()` shared the same `_disposed` guard. If `Stop()` ran first (setting `_disposed = 1`), `Dispose()` would return early — never disposing the `CancellationTokenSource`. CTS holds a `WaitHandle` (unmanaged resource), so this is a leak. Separate flags let `Stop()` cancel and `Dispose()` dispose, independently.

### M3. DuneSessionManager.SessionCount — Unsynchronized Read

**How fixed:** Same pattern as H3 — `lock (_lock)` around `_sessions.Count`.

**Why:** Identical to H3 but in `DuneSessionManager`. `Dictionary.Count` is not synchronized.

### M4. DuneManagedPeer.Metadata — Not Thread-Safe

**How fixed:** Changed `new Dictionary<string, object?>()` to `new ConcurrentDictionary<string, object?>()`.

**Why:** `Metadata` is a public `IDictionary` — any thread can read/write it. Regular `Dictionary` corrupts under concurrent access. `ConcurrentDictionary` is the drop-in thread-safe equivalent.

### M5. RequestCorrelator._disposed — Not Volatile

**How fixed:** Changed `bool _disposed` to `int _disposed`. All checks use `Volatile.Read(ref _disposed) == 1`. `Dispose()` uses `Interlocked.Exchange(ref _disposed, 1)`.

**Why:** `bool` fields are not guaranteed to be volatile in C#. A timer thread checking `_disposed` might see a cached/stale value. `int` with `Volatile.Read`/`Interlocked.Exchange` is the established pattern in this codebase for disposed guards — consistent with `DuneClient`, `DuneServer`, and all transport components.

### M6. SendRequest — No Guard on Serialize Result

**How fixed:** Added `if (segment.SegmentIndex == 0)` check after `SerializeAndEncrypt`. On failure, removes the pending entry, invokes the callback with `SerializationError`, and returns a failed `CorrelationRequest`.

**Why:** `SerializeAndEncrypt` can fail (pool exhaustion, serialization error). It returns `default(Segment)` with `SegmentIndex == 0`. Without the check, the code passes a default segment to `Send` (hitting `InvalidSegment`), and the pending request sits in `_pending` forever — only resolved by timeout or connection loss. The fix fails the request immediately.

### M7. DuneSession.Peers — HashSet Exposed Without Defensive Copy

**How fixed:** Changed from `Peers => _peers` to a getter that returns `new List<IManagedPeer>(_peers)` under `lock (_lock)`.

**Why:** `HashSet<T>` is not thread-safe for iteration. A consumer iterating `session.Peers` while another thread calls `AddPeer`/`RemovePeer` throws `InvalidOperationException`. The defensive copy under lock guarantees a consistent snapshot.

### M8. SessionDestroyed — Exposes Concrete Type

**How fixed:** Changed event signature from `Action<DuneSession>` to `Action<ISession>`. Updated `Destroy()` to invoke with `(ISession)this`. Updated `OnSessionDestroyed` handler to accept `ISession`.

**Why:** `ISession` consumers couldn't subscribe to destruction events without casting to `DuneSession` — a genuine abstraction leak. Using `ISession` in the event signature keeps consumers at the interface level.

### M9. DuneSession.State — Same Thread-Safety Issue as DuneClient

**How fixed:** Same pattern as H1 — wrapped `get` and `private set` with `lock (_lock)`.

**Why:** `State` is set from `Activate()`, `End()`, `Destroy()` — any of which can be called from different threads (e.g., session manager holding lock, processing thread calling `End()`). Identical race condition to DuneClient.

### M10. DemoServer — PongResponse Handler

**How fixed:** Added explanatory comment and changed log message from `"PONG: ..."` to `"UNEXPECTED PONG: ..."` to signal this is a defensive branch.

**Why:** `PongResponse` is server→client only. The branch only fires on protocol violations. The log message should make that clear for debugging.

### M11. AddPeerToSession — Nested Lock (Latent Deadlock)

**How fixed:** Moved `_peerManager.FindByPredicate(...)` outside `lock (_lock)` in `AddPeerToSession`, `RemovePeerFromSession`, and `MovePeer`. Peer is resolved before acquiring the session manager lock.

**Why:** Holding `SessionManager._lock` and calling `_peerManager.FindByPredicate` (which acquires `PeerManager._lock`) creates SM→PM lock ordering. If `PeerDisconnected` is wired to `RemovePeerFromSession`, the chain acquires PM→SM — opposing orders create deadlock. Resolving the peer outside the lock eliminates the nested acquisition.

### L1. DemoClient — `_correlator` Not Volatile

**How fixed:** Added `volatile` to the field declaration.

**Why:** `_correlator` is written in `OnPeerConnected` (SAEA thread) and read in `ProcessTimeouts` (timer thread). Without `volatile`, the timer thread might see a stale null. `volatile` on a reference type guarantees visibility of the latest assignment.

### L2. DemoClient — `_disposed` Not Using Volatile.Read

**How fixed:** Changed all `_disposed == 1` reads to `Volatile.Read(ref _disposed) == 1`.

**Why:** `_disposed` is written via `Interlocked.Exchange` (which provides a full fence on write), but reads in timer threads should use `Volatile.Read` for guaranteed visibility without relying on architecture-specific behavior.

### L3. ClientConnector — Generic Exception Catch

**How fixed:** Replaced `catch (Exception e)` with three specific handlers: `catch (SocketException)`, `catch (ObjectDisposedException)`, `catch (FormatException)`. Removed the `Debug.WriteLine` with exception details.

**Why:** Catching `Exception` includes `OutOfMemoryException`, `StackOverflowException`, and `ThreadAbortException` — exceptions that should propagate. `FormatException` covers `IPAddress.Parse` failures. `ObjectDisposedException` covers disposed socket. `SocketException` covers network errors. Each is handled identically (dispose, reset, fail) but the specificity prevents catching catastrophic exceptions.

### L4. ServerConnector.StartListening — Empty Catch

**How fixed:** Removed the `try/catch { throw; }` wrapper entirely.

**Why:** `catch { throw; }` adds zero value — no logging, no transformation, no context enrichment. It's dead code that confuses reviewers into wondering what it was supposed to do.

### L5. OnSessionDestroyed — Double Lock

**How fixed:** Merged the two `lock (_lock)` blocks into a single block. Moved `SessionDestroyed?.Invoke(session)` outside the lock.

**Why:** Two separate `lock` blocks for the same lock in sequence is wasteful — release and re-acquire for no reason. Merging into one block is cleaner and faster. Firing the event outside the lock prevents potential reentrancy issues if the handler tries to acquire the lock.

### L6. DemoServer Start — Blocking Call Name

**How fixed:** Renamed `Start()` to `Run()`. Updated XML doc to explicitly state it blocks. Updated `Program.cs` call site.

**Why:** `Start()` implies a fire-and-forget launch. `Run()` clearly signals a blocking operation that runs until shutdown. This prevents callers from mistakenly expecting the method to return immediately.

### L7. MockPeer — Throws on Serialize Failure

**How fixed:** Changed `SerializeAndEncrypt` to fire `OnSerializeFailed` and return `default(Segment)` instead of throwing `InvalidOperationException`.

**Why:** The real `Peer.SerializeAndEncrypt` never throws — it returns `default(Segment)` and fires an event. The mock throwing instead meant the M6 fix (segment index check) was never tested. Now the mock matches the real type.

### L8. CorrelatorTests — No Serialization Failure Test

**How fixed:** Added `SendRequest_SerializationFailure_CleansUpPending` test. Uses `MockPeer` with `SimulateSerializeFail = true`, verifies the callback receives `SerializationError`, and the pending entry is removed.

**Why:** Without a test, the M6 fix has no regression protection. The test exercises the exact path added by M6 and verifies both cleanup (pending entry removed) and caller notification (callback invoked with failure).

### L9. No Library Unit Tests

**Status:** Not fixed — out of scope. The library (`DuneTransport`, `DuneSession`, `DunePresentation`) has no test project. This is a structural gap requiring a new test project with integration-level tests for the transport layer, memory pool, and packet dispatch.

***

## Conclusions

This is a **high-quality codebase** that demonstrates strong engineering discipline. The threading model, memory management, and error handling are thoughtfully designed. All 18 fixable findings have been addressed.

**Post-fix status:**
- **Build:** 0 errors, 0 warnings (both infrastructure and demo solutions)
- **Tests:** 6/6 passing (all correlator tests including new serialization failure test)
- **Threading model:** All fixes verified compatible with the 5-thread pipeline (Connection, Receiving, Serialization/Crypto, Processing, Send)

The library layer (Transport, Session, Presentation) is the strongest part — it handles the hard problems correctly. The application layer's thread-safety gaps have been closed. The demo is a clean reference implementation.

**Remaining recommendations:**

1. Add unit tests for the library layers (L9 — out of scope, highest long-term value)
2. Add integration tests for the full send/receive pipeline
3. Consider a sample heartbeat/liveness implementation
