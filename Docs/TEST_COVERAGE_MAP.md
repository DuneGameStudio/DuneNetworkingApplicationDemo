# Test Coverage Map

Inventory of every testable class and behavior across the codebase, grouped by project.

---

## DuneTransport

### SegmentedBuffer
- Construction with custom array length and segment count
- `TryReserveSegment` — success path returns valid segment with correct memory slice
- `TryReserveSegment` — exhaustion returns false with default segment
- `ReleaseMemory` — normal release returns segment to pool
- `ReleaseMemory` — idempotent: second release does not double-enqueue
- `ReleaseMemory` — throws on out-of-range segment index
- `GetRegisteredMemory` — returns correct slice for valid segment/length
- `GetRegisteredMemory` — rejects out-of-range segment number
- `GetRegisteredMemory` — rejects length exceeding segment size
- `FreeCount` — tracks available segments accurately across reserve/release cycles
- Concurrent reserve and release from multiple threads

### Segment
- `Release` — invokes callback with correct segment index
- `Release` — no-throw on default segment (null callback)

### Transport
- Construction — throws on null socket, initializes send and receive pools
- `ReceiveAsync` — fires `OnPacketReceiveFailed(ObjectDisposed)` when disposed
- `ReceiveAsync` — fires `OnPacketReceiveFailed(SocketDisconnected)` when disconnected
- `ReceiveAsync` — fires `OnPacketReceiveFailed(ReceiveAlreadyPending)` on double call
- `ReceiveAsync` — fires `OnPacketReceiveFailed(PoolExhausted)` when pool empty
- `ReceiveAsync` — transitions to header phase, issues socket receive
- Header receive — partial header data continues reassemble
- Header receive — zero bytes triggers `OnPacketReceiveFailed(SocketDisconnected)`
- Header receive — zero-length payload triggers `OnPacketReceiveFailed(ProtocolError)`
- Header receive — oversized payload triggers `OnPacketReceiveFailed(ProtocolError)`
- Header receive — payload pool exhaustion triggers `OnPacketReceiveFailed(PoolExhausted)`
- Header receive — success transitions to payload phase
- Payload receive — full delivery slices segment, fires `OnPacketReceived`
- Payload receive — handler exception releases segment, fires `OnPacketReceiveFailed(HandlerFailed)`
- `TryReserveSendPacket` — returns false when disposed
- `TryReserveSendPacket` — returns false when pool exhausted
- `TryReserveSendPacket` — slices memory to skip header region
- `SendAsync` — fires `OnPacketSendFailed(ObjectDisposed)` when disposed
- `SendAsync` — fires `OnPacketSendFailed(SocketDisconnected)` when disconnected
- `SendAsync` — fires `OnPacketSendFailed(SendAlreadyPending)` on double call
- `SendAsync` — fires `OnPacketSendFailed(InvalidSegment)` on bad segment
- `SendAsync` — writes 2-byte length header, issues socket send
- `SendAsync` — processes synchronous completion inline
- `SendAsync` — catches socket exception, fires failure
- Send callback — dispose race silently releases segment
- Send callback — socket error fires failure with segment ownership
- Send callback — success releases segment, fires `OnPacketSent`
- `Dispose` — idempotent
- `Dispose` — releases in-flight receive and send segments
- `Dispose` — unregisters and disposes SAEAs
- `Dispose` — does not dispose underlying socket

---

## DuneSession

### Connection
- Construction — throws on null socket, creates transport, wires receive failure handler
- `IsConnected` — true only when connected flag and transport are both connected
- `DisconnectAsync` — no-op when disposed
- `DisconnectAsync` — no-op when already disconnected
- `DisconnectAsync` — idempotent via in-flight guard
- `OnDisconnected` — fired on transport disconnect
- `OnDisconnected` — fired on transport receive failure (SocketDisconnected only)
- `Dispose` — idempotent, disposes transport and socket

### ClientConnector
- `ConnectAsync` — returns false when already connected
- `ConnectAsync` — returns false when connection already in-flight
- `ConnectAsync` — success fires `OnConnected` with Connection wrapper
- `ConnectAsync` — failure disposes socket, fires `OnConnectFailed`
- `ConnectAsync` — catches FormatException, fires `OnConnectFailed`
- `ConnectAsync` — catches ObjectDisposedException, fires `OnConnectFailed`
- `ConnectAsync` — synchronous completion path
- `Dispose` — idempotent, cleans up socket and connection

### ServerConnector
- `StartListening` — binds address:port, sets listening flag
- `StartListening` — no-op with warning when already listening
- `StopListening` — idempotent, closes socket
- `AcceptConnection` — no-op when not listening
- `AcceptConnection` — success fires `OnClientConnected`
- `AcceptConnection` — failure fires `OnAcceptFailed`
- `AcceptConnection` — catches ObjectDisposedException
- `AcceptConnection` — catches SocketException
- `AcceptConnection` — processes after-stop accept (early return)
- `Dispose` — idempotent, unsubscribes, disposes socket and SAEA

---

## DunePresentation

### Peer
- Construction — throws on null connection, throws on null registry, accepts null encryptor
- `SerializeAndEncrypt` — pool exhaustion fires `OnSerializeFailed(PoolExhausted)`, returns default
- `SerializeAndEncrypt` — serialization failure releases segment, fires error, returns default
- `SerializeAndEncrypt` — exception path releases segment, fires error, returns default
- `SerializeAndEncrypt` — success returns segment
- `DecryptAndDeserialize` — null encryptor skips decryption
- `DecryptAndDeserialize` — decrypt failure fires `OnDeserializeFailed(DecryptError)`
- `DecryptAndDeserialize` — header read failure fires `OnDeserializeFailed(SerializationError)`
- `DecryptAndDeserialize` — registry miss releases segment, fires `OnDeserializeFailed(RegistryError)`
- `DecryptAndDeserialize` — factory exception propagates
- `DecryptAndDeserialize` — deserialize false fires `OnDeserializeFailed(DeserializeError)`
- `DecryptAndDeserialize` — success returns packet tuple
- `Send` — delegates to transport
- `Dispose` — idempotent, disposes connection

### PacketRegistry
- `RegisterHandler` — throws on null handler
- `RegisterHandler` — throws on duplicate packet ID
- `RegisterHandler` — stores factory and invoke delegate
- `TryGetEntry` — returns true for registered ID
- `TryGetEntry` — returns false for unregistered ID

### PeerClient
- Construction — throws on null registry, creates default connector when null
- `ConnectAsync` — delegates to connector
- `OnPeerConnected` — invokes encryptor factory, creates peer, fires event
- `OnConnectFailed` — forwards error code
- `Dispose` — idempotent, unsubscribes, disposes connector

### PeerServer
- Construction — throws on null registry, creates default connector when null
- `StartListening` / `StopListening` / `AcceptConnection` — delegate to connector
- `OnPeerConnected` — invokes encryptor factory, creates peer, fires event
- `OnAcceptFailed` — forwards error
- `Dispose` — idempotent, unsubscribes, disposes connector

---

## DuneApplication

### DuneManagedPeer
- Construction — throws on null peer, generates unique PeerId, captures ConnectedAt
- `Uptime` — returns elapsed time when connected
- `Uptime` — returns zero when disconnected
- `Metadata` — ConcurrentDictionary, read/write access
- `DisconnectAsync` — delegates to underlying peer
- `Dispose` — idempotent, disposes peer

### CorrelationStrategy
- `GenerateCorrelationId` — returns unique non-default Guid
- `Matches` — true when IDs equal
- `Matches` — false when IDs differ

### CorrelatedPacketBase
- `TryWriteCorrelationId` — returns false when buffer too small
- `TryWriteCorrelationId` — writes 16 bytes, returns true
- `TryReadCorrelationId` — returns false when buffer too small
- `TryReadCorrelationId` — reads 16 bytes, reconstructs Guid
- Round-trip — write then read produces identical Guid

### CorrelationResult
- `CreateSuccess` — populates response, id, elapsed; Success true; FailureReason null
- `CreateFailure` — populates id, elapsed, reason; Success false; Response null

### ReconnectPolicy
- Default constructor — all values zero/false
- Parameterized constructor — clamps MaxAttempts to ≥1
- Parameterized constructor — clamps InitialDelay to ≥1s, defaults to 1s
- Parameterized constructor — clamps MaxDelay to ≥30s, defaults to 30s
- Parameterized constructor — clamps BackoffMultiplier to [0.1, 10.0]

### RequestCorrelator
- Construction — throws on null peer, defaults strategy when null
- `RegisterCorrelation` — throws when disposed
- `SendRequest` — throws when disposed
- `SendRequest` — throws on null request or null callback
- `SendRequest` — throws on timeout ≤ 0
- `SendRequest` — throws when correlation pair not registered
- `SendRequest` — success path: registers pending entry, serializes, sends
- `SendRequest` — serialize failure: cleans pending, fires failure callback
- `CancelRequest` — throws when disposed
- `CancelRequest` — returns false when ID not found
- `CancelRequest` — removes entry, fires cancellation callback
- `ClearPendingRequests` — throws when disposed
- `ClearPendingRequests` — fires cancellation on all pending
- `OnResponse` — throws when disposed
- `OnResponse` — throws on null response
- `OnResponse` — silent no-op when ID not found
- `OnResponse` — type match fires success
- `OnResponse` — type mismatch fires failure
- `OnConnectionLost` — throws when disposed
- `OnConnectionLost` — fails all pending with ConnectionLost
- `ProcessTimeouts` — throws when disposed
- `ProcessTimeouts` — fires timeout for expired entries only
- `PendingRequests` — returns snapshot with correct elapsed time
- `Dispose` — idempotent, cancels all pending, clears dictionary

---

## DuneClient

### DuneClient
- Construction — throws on null registry, initial state Disconnected
- `Connect` — no-op when disposed, sets state to Connecting, stores address/port, resets attempts
- `OnPeerConnected` — early return when disposed, creates managed peer, wires disconnect
- `OnPeerConnected` — sets state to Connected, fires PeerConnected
- `OnConnectFailed` — early return when disposed
- `OnConnectFailed` — no address: sets FailedMaxRetries, fires PeerDisconnected
- `OnConnectFailed` — reconnect enabled: schedules backoff, fires Reconnecting
- `OnConnectFailed` — max retries exceeded: sets FailedMaxRetries
- `Disconnect` — calls peer disconnect, clears current peer, resets attempts
- `Dispose` — idempotent, unsubscribes, disposes peer client and current peer
- State transitions: Disconnected → Connecting → Connected
- State transitions: Connecting → FailedMaxRetries
- State transitions: Connected → Disconnected → Reconnecting → Connected
- State transitions: Reconnecting → FailedMaxRetries (max attempts)
- State setter — only fires event when value changes
- State setter — fires event outside lock

---

## DuneServer

### DuneServer
- Construction — creates registry, server, peer manager, session manager, default session
- `StartListening` / `StopListening` / `AcceptConnection` — delegate to PeerServer
- `OnServerPeerConnected` — creates managed peer, adds to manager and default session
- `DisconnectPeer` / `FindByPredicate` / `FindByPredicateAll` — delegate to peer manager
- `Create` / `Destroy` / `AddPeerToSession` / `RemovePeerFromSession` / `MovePeer` — delegate to session manager
- `GetSessionForPeer` / `GetSession` — delegate to session manager
- Event passthroughs — subscribe/unsubscribe on underlying components
- `Dispose` — idempotent, unsubscribes, disposes all components

### DunePeerManager
- `AddPeer` — adds to list, fires PeerConnected
- `RemovePeer` — removes from list, fires PeerDisconnected (reason None)
- `Peers` — returns defensive copy
- `PeerCount` — returns correct count under lock
- `DisconnectPeer` — finds by ID, disconnects, disposes outside lock, removes
- `DisconnectPeer` — no-op when not found
- `FindByPredicate` — returns first match or null
- `FindByPredicateAll` — returns all matches as new list
- `Dispose` — disposes all peers, clears collection

### DuneSession
- Construction — unique SessionId, name, metadata defaults to empty, state Created
- `Activate` — transitions to Active, fires StateChanged
- `End` — transitions to Ending, fires StateChanged
- `Destroy` — transitions to Destroyed, fires StateChanged and SessionDestroyed
- State setter — only fires event when value changes, fires outside lock
- `AddPeer` — adds to HashSet, fires PeerJoined (no duplicates)
- `RemovePeer` — returns true if removed, fires PeerLeft
- `RemovePeer` — returns false if not member
- `Peers` — returns defensive copy
- `Dispose` — calls Destroy

### DuneSessionManager
- Construction — accepts peer manager reference
- `Create` — creates session, adds to collection, subscribes SessionDestroyed, fires event
- `Destroy` — removes from collection, disposes session
- `OnSessionDestroyed` — removes session, clears peer mappings, fires SessionDestroyed
- `AddPeerToSession` — resolves peer outside lock, handles move case
- `AddPeerToSession` — no-op when peer or session not found
- `RemovePeerFromSession` — resolves peer outside lock, removes mapping, removes from session
- `MovePeer` — resolves peer outside lock, removes from old, adds to new, fires PeerMoved
- `GetSessionForPeer` — returns session or null
- `GetSession` — returns session or null
- `Sessions` — returns defensive copy
- `SessionCount` — returns correct count under lock
- `Dispose` — disposes all sessions, clears mappings
