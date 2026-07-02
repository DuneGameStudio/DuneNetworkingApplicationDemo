# DuneNetworkingApplicationDemo

Demonstration application for the DuneNetworkingApplicationInfrastructure library.

Exercises the exposed application APIs -- `DuneServer`, `DuneClient`, `DuneApplication` abstractions -- exactly as a consuming application would.

## Projects

| Project     | Description                                                                                                | Target         |
| ----------- | ---------------------------------------------------------------------------------------------------------- | -------------- |
| DemoPackets | Demo packet types (ping/pong, login, session command, broadcast, echo, encryptors)                         | netstandard2.1 |
| DemoServer  | Console server using `PeerServer`, `DunePeerManager`, `DuneSessionManager` with a 5-thread pipeline        | net8.0         |
| DemoClient  | Console client using `DuneClient` with `RequestCorrelator`, login flow, session commands, and reconnection | net8.0         |
| DemoTests   | Unit and integration tests across transport, session, presentation, application, and E2E scenarios         | net8.0         |

## Building

```Shell
dotnet build DuneNetworkingApplicationDemo.sln
```

## Running

### Server

```Shell
# Without encryption
dotnet run --project DemoServer

# With XOR encryption (key 0xAB)
dotnet run --project DemoServer --encrypt
```

The server listens on `127.0.0.1:5000` by default. Press Enter to shut down.

### Client

```Shell
# Connects to server on 127.0.0.1:5000
dotnet run --project DemoClient

# With encryption flag (server-side only; see Known Limitations)
dotnet run --project DemoClient --encrypt
```

Press Enter to shut down.

## Features Demonstrated

* **Connection Management** -- connect, disconnect, state transitions, reconnection with exponential backoff
* **Request/Response Correlation** -- `RequestCorrelator` with timeout processing, cancellation, and connection-loss handling
* **Login Flow** -- `LoginRequest`/`LoginResponse` correlation; client waits for accepted login before proceeding
* **Session Management** -- create, join, list, leave, and destroy sessions via `SessionCommand`
* **Broadcast** -- `BroadcastMessage` packet type registered and handled
* **Echo** -- `EchoPacket` round-trip
* **Ping/Pong** -- periodic `PingRequest`/`PongResponse` with latency reporting
* **Encryption** -- XOR cipher demo via `--encrypt` flag on the server; `PassThroughEncryptor` and `XorEncryptor` implementations
* **Transport Event Wiring** -- `OnPacketSent`, `OnPacketSendFailed`, `OnSerializeFailed`, `OnDeserializeFailed`
* **Correlator API** -- `CancelRequest`, `ClearPendingRequests`, `PendingRequests` introspection
* **Reconnection** -- client-side reconnection policy with configurable attempts, delay, and backoff multiplier
* **5-Thread Pipeline** -- receive, deserialize, process, serialize, send as separate concurrent stages

## Running Tests

```Shell
dotnet test DuneNetworkingApplicationDemo.sln
```

See [TEST\_COVERAGE\_MAP.md](Docs/TEST_COVERAGE_MAP.md) for the full coverage inventory.

## Known Limitations

* **Client-side encryption not wired:** `DuneClient` constructs its own `PeerClient` internally without exposing an encryptor factory parameter. The `--encrypt` flag on the demo client is informational only; encryption is only applied server-side via `PeerServer`.
* **DuneServer registry limitation:** `DuneServer.DuneServer` creates its own `PacketRegistry` internally; the demo server composes infrastructure components manually to allow custom packet handler registration. The library's `DuneServer` does not expose the registry for external configuration.

