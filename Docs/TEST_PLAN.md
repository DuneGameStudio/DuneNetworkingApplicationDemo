# Test Plan

Execution strategy for building test projects per library, ordered by dependency.

---

## Phase 1 — DuneTransport Tests

**Rationale**: Foundation layer. All other layers depend on buffer management and transport framing.

### 1.1 SegmentedBuffer
- Reserve a single segment, verify SegmentIndex, Memory offset, FreeCount decrease
- Reserve all segments, verify pool exhausted
- Release segment, verify FreeCount increase
- Release same segment twice, verify no double-enqueue (FreeCount unchanged)
- Release index 0 and index N+1, verify exception
- GetRegisteredMemory on valid segment, verify memory slice
- GetRegisteredMemory on out-of-range index, verify false
- GetRegisteredMemory with length > segmentSize, verify false
- Spin N threads doing concurrent reserve/release, verify no double-allocate and final FreeCount matches

### 1.2 Segment
- Create segment with callback, call Release, verify callback invoked with correct index
- Create default segment, call Release, verify no exception

### 1.3 Transport

**Strategy**: Requires a real socket. Use a loopback pair (two sockets connected via a socket pair or localhost) to simulate I/O.

- Construct with null socket, verify exception
- ReceiveAsync when disposed, verify failure event
- ReceiveAsync when disconnected, verify failure event
- ReceiveAsync twice without completion, verify ReceiveAlreadyPending
- ReceiveAsync with exhausted pool, verify PoolExhausted
- Send nothing on socket, verify receive waits (partial header path)
- Send 1 byte on socket, verify partial header continues
- Send 2-byte header with zero payload, verify ProtocolError
- Send 2-byte header with payload > segmentSize, verify ProtocolError
- Send valid header+payload, verify OnPacketReceived fires with correct segment
- Dispose while receive in-flight, verify segment released on callback
- SendAsync when disposed, verify failure
- SendAsync when disconnected, verify failure
- SendAsync twice without completion, verify SendAlreadyPending
- SendAsync with bad segment index, verify InvalidSegment
- Send valid segment, verify OnPacketSent fires
- Dispose twice, verify no exception
- Dispose with in-flight send and receive, verify both segments released

---

## Phase 2 — DuneSession Tests

**Rationale**: Wraps transport with connection lifecycle. Requires socket I/O.

### 2.1 Connection
- Construct with null socket, verify exception
- IsConnected true after construction
- IsConnected false after disconnect
- DisconnectAsync idempotent — call twice, verify single disconnect path
- OnDisconnected fires when transport receive fails with SocketDisconnected
- Dispose idempotent — call twice, verify no exception
- Dispose disposes socket

### 2.2 ClientConnector
- ConnectAsync when already connected, verify false
- ConnectAsync twice simultaneously, verify only one succeeds
- Mock or use real server for connect success → OnConnected fires
- Connect to non-existent server → OnConnectFailed fires
- Pass invalid address string → OnConnectFailed fires
- Dispose idempotent

### 2.3 ServerConnector
- StartListening on free port, verify IsListening true
- StartListening again, verify no double-bind
- StopListening, verify IsListening false
- StopListening again, verify no exception
- AcceptConnection after client connects → OnClientConnected fires
- AcceptConnection when not listening → no-op
- Dispose idempotent

---

## Phase 3 — DunePresentation Tests

**Rationale**: Packet serialization/deserialization is pure logic — mock the connection.

### 3.1 PacketRegistry
- Register handler, verify TryGetEntry returns true
- Register duplicate ID, verify exception
- Register with null handler, verify exception
- TryGetEntry for unregistered ID, verify false

### 3.2 Peer

**Strategy**: Mock IConnection and ITransport to control serialization behavior.

- Construct with null connection, verify exception
- Construct with null registry, verify exception
- Construct with null encryptor, verify no exception (encryption disabled)
- Mock TryReserveSendPacket returns false → OnSerializeFailed(PoolExhausted), returns default
- Mock Serialize returns false → OnSerializeFailed(SerializationError), returns default
- Mock Serialize throws → segment released, OnSerializeFailed, returns default
- Mock TryReserveSendPacket returns true, Serialize succeeds → returns valid segment
- DecryptAndDeserialize with null encryptor → skips decrypt, proceeds to header
- DecryptAndDeserialize with encryptor that throws → OnDeserializeFailed(DecryptError)
- DecryptAndDeserialize with bad header → OnDeserializeFailed(SerializationError)
- DecryptAndDeserialize with unregistered packet ID → segment released, OnDeserializeFailed(RegistryError)
- DecryptAndDeserialize with factory that throws → exception propagates
- DecryptAndDeserialize with packet that returns false → OnDeserializeFailed(DeserializeError)
- DecryptAndDeserialize success → returns packet tuple
- Dispose idempotent

### 3.3 PeerClient
- Construct with null registry, verify exception
- Construct with null connector, verify default created
- ConnectAsync delegates to connector
- Mock connector fires OnConnected → encryptor factory invoked, peer created, event fired
- Mock connector fires OnConnectFailed → error forwarded
- Dispose idempotent

### 3.4 PeerServer
- Construct with null registry, verify exception
- Construct with null connector, verify default created
- StartListening / StopListening / AcceptConnection delegate to connector
- Mock connector fires OnClientConnected → peer created, event fired
- Mock connector fires OnAcceptFailed → error forwarded
- Dispose idempotent

---

## Phase 4 — DuneApplication Tests

**Rationale**: Most logic is pure (correlator, strategy, policy) — mock the peer. Minimal socket I/O needed.

### 4.1 CorrelationStrategy
- Generate two IDs, verify not equal and not default
- Matches with same ID, verify true
- Matches with different ID, verify false

### 4.2 CorrelatedPacketBase
- TryWriteCorrelationId with 15-byte buffer, verify false
- TryWriteCorrelationId with 16-byte buffer, verify true, 16 bytes written
- TryReadCorrelationId with 15-byte buffer, verify false
- TryReadCorrelationId with 16-byte buffer, verify true, correct Guid
- Round-trip: write then read, verify identical Guid

### 4.3 CorrelationResult
- CreateSuccess, verify Success=true, Response populated, FailureReason null
- CreateFailure, verify Success=false, Response null, FailureReason set

### 4.4 ReconnectPolicy
- Default constructor, verify all defaults
- Parameterized: pass 0 for max attempts, verify clamped to 1
- Parameterized: pass null/zero for initial delay, verify clamped to 1s
- Parameterized: pass null/zero for max delay, verify clamped to 30s
- Parameterized: pass 0.01 for multiplier, verify clamped to 0.1
- Parameterized: pass 100 for multiplier, verify clamped to 10.0

### 4.5 DuneManagedPeer
- Construct with null peer, verify exception
- Verify unique PeerId, ConnectedAt set
- Uptime when connected > 0
- Uptime when disconnected = 0
- Dispose idempotent

### 4.6 RequestCorrelator

**Strategy**: Use existing MockPeer (already proven in demo tests). Extend with additional scenarios.

- Construct with null peer, verify exception
- Construct with null strategy, verify default created
- RegisterCorrelation, verify SendRequest accepts registered pair
- SendRequest when disposed, verify exception
- SendRequest with null request, verify exception
- SendRequest with null callback, verify exception
- SendRequest with timeout ≤ 0, verify exception
- SendRequest with unregistered pair, verify exception
- SendRequest success → callback invoked on OnResponse with match
- SendRequest with serialize failure → callback invoked with SerializationError, pending empty
- CancelRequest with valid ID → callback invoked with Cancelled
- CancelRequest with invalid ID → returns false
- ClearPendingRequests → all callbacks invoked with Cancelled
- OnResponse with matching type → success callback
- OnResponse with mismatching type → failure callback with Mismatch
- OnResponse with unknown ID → silent no-op
- OnResponse when disposed, verify exception
- OnConnectionLost → all pending failed with ConnectionLost
- ProcessTimeouts past deadline → timeout callback
- ProcessTimeouts before deadline → no callback
- ProcessTimeouts when disposed, verify exception
- PendingRequests returns correct snapshot
- Dispose idempotent — second call no-ops, no double-cancel

---

## Phase 5 — DuneClient Tests

**Rationale**: Orchestrates PeerClient with state machine. Mock PeerClient to drive callbacks.

### 5.1 DuneClient

**Strategy**: Mock PeerClient to control when OnPeerConnected and OnConnectFailed fire.

- Construct with null registry, verify exception
- Initial state = Disconnected
- Connect → state = Connecting
- Mock OnPeerConnected fires → state = Connected, CurrentPeer set, PeerConnected fires
- Mock OnConnectFailed fires (no address) → state = FailedMaxRetries, PeerDisconnected fires
- OnPeerConnected after Dispose → early return, no state change
- OnConnectFailed after Dispose → early return, no state change
- Disconnect → state = Disconnected, attempts reset
- Reconnect flow: Connect → fail → state = Reconnecting → delay → Connect again → success
- Max retries: connect → fail × N → state = FailedMaxRetries
- Dispose idempotent
- State setter only fires event on actual change
- State setter fires event outside lock

---

## Phase 6 — DuneServer Tests

**Rationale**: Server-side state management is pure logic — mock peer manager reference.

### 6.1 DuneSession
- Construction → state = Created, unique SessionId
- Activate → state = Active, StateChanged fires
- End → state = Ending, StateChanged fires
- Destroy → state = Destroyed, StateChanged fires, SessionDestroyed fires
- State setter only fires event on change, outside lock
- AddPeer → PeerJoined fires, peer in collection
- AddPeer duplicate → PeerJoined does not fire again
- RemovePeer → PeerLeft fires, returns true
- RemovePeer non-member → no event, returns false
- Peers returns defensive copy (mutation of return value doesn't affect internal state)
- Dispose calls Destroy

### 6.2 DunePeerManager
- AddPeer → PeerConnected fires, PeerCount = 1
- RemovePeer → PeerDisconnected fires, PeerCount = 0
- RemovePeer non-member → no event
- Peers returns defensive copy
- DisconnectPeer by ID → peer disconnected, disposed, removed
- DisconnectPeer not found → no-op
- FindByPredicate → returns match or null
- FindByPredicateAll → returns all matches
- Dispose → all peers disposed, collection cleared

### 6.3 DuneSessionManager
- Create → session added, SessionCreated fires
- Destroy → session removed, disposed, OnSessionDestroyed clears peer mappings, SessionDestroyed fires
- AddPeerToSession → peer added to session
- AddPeerToSession when peer in another session → moves peer, fires PeerMoved
- AddPeerToSession when peer not found → no-op
- AddPeerToSession when session not found → no-op
- RemovePeerFromSession → peer removed from session, mapping cleared
- MovePeer → removes from old, adds to new, fires PeerMoved
- MovePeer when peer not found → no-op
- MovePeer when target session not found → no-op
- GetSessionForPeer → returns correct session
- GetSessionForPeer unmapped → returns null
- GetSession → returns session or null
- Sessions returns defensive copy
- SessionCount under lock
- Dispose → all sessions disposed, mappings cleared

### 6.4 DuneServer
- Construction → default session created and activated
- OnServerPeerConnected → peer added to manager and default session
- Event passthroughs wire correctly
- Delegate methods forward to correct component
- Dispose idempotent

---

## Execution Order

| Phase | Library | Depends On |
|-------|---------|-----------|
| 1 | DuneTransport | — |
| 2 | DuneSession | DuneTransport |
| 3 | DunePresentation | DuneTransport, DuneSession |
| 4 | DuneApplication | DunePresentation (mocked) |
| 5 | DuneClient | DuneApplication (mocked) |
| 6 | DuneServer | DuneApplication (mocked) |

Build phase 1 first. Each subsequent phase can run independently with mocks — no need to wait for lower-layer tests to pass. All phases share the same test project to reduce infrastructure overhead.

---

## Test Infrastructure

- **Framework**: xUnit (already used in DemoTests)
- **Assertions**: xUnit Assert
- **Mocking**: Hand-rolled mocks (no external mocking library — interfaces are simple enough)
- **One test project** (`DuneTests`) that references all six library projects
- **Target framework**: net8.0 (matches DemoTests)
- **Naming**: `{ClassName}_{Method}_{Scenario}` — e.g., `SegmentedBuffer_Release_Idempotent`
