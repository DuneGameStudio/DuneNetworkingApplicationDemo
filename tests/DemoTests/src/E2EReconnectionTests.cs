using System;
using System.Net;
using System.Net.Sockets;
using System.Linq;
using System.Reflection;
using System.Threading;
using System.Threading.Tasks;
using DuneApplication.Peer;
using DuneApplication.Peer.Interfaces;
using DunePresentation.Packet;
using DunePresentation.Packet.Interfaces;
using DemoPackets;
using DemoServer;
using DuneClient;
using ClientType = DuneClient.DuneClient;
using Xunit;

namespace DemoTests
{
    /// <summary>
    /// E2E tests for client reconnection after mid-session disconnect.
    /// Goal: verify whether DuneClient reconnects when a connected server drops
    /// and comes back on the same port — or whether it just stays Disconnected.
    /// </summary>
    public class E2EReconnectionTests : IDisposable
    {
        private DemoServer.DemoServer? _server;
        private ClientType? _client;
        private readonly int _port;

        public E2EReconnectionTests()
        {
            // Find an available port by binding a probe socket
            using var probe = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp);
            probe.SetSocketOption(SocketOptionLevel.Socket, SocketOptionName.ReuseAddress, 1);
            probe.Bind(new IPEndPoint(IPAddress.Loopback, 0));
            _port = ((IPEndPoint)probe.LocalEndPoint!).Port;
        }

        public void Dispose()
        {
            // No-op — cleanup is handled by AsyncDispose() called explicitly in each test
        }

        private async Task AsyncDispose()
        {
            try { _client?.Disconnect(); } catch { }
            try { await _client.DisposeAsync().ConfigureAwait(false); } catch { }
            try { _server?.Stop(); } catch { }
            try { await _server.DisposeAsync().ConfigureAwait(false); } catch { }
        }

        /// <summary>
        /// Connects a client with reconnection ENABLED, then stops the server
        /// to simulate a mid-session disconnect. Observes what state the client
        /// transitions to — does it attempt reconnection or just stay Disconnected?
        /// </summary>
        [Fact(Timeout = 60000)]
        public async Task E2E_MidSessionDisconnect_WithReconnectEnabled_ObservesBehaviorAsync()
        {
            // ── Arrange: Start server, connect client WITH reconnection enabled ──

            _server = new DemoServer.DemoServer();
            _server.StartListening("127.0.0.1", _port);
            _server.StartPipeline();

            var registry = new PacketRegistry();
            registry.RegisterHandler<PongResponse>(0x0002, null!, _ => (pong) => { });

            _client = new ClientType(registry);

            // Enable reconnection with SHORT delays so the test completes quickly
            _client.ReconnectPolicy = new ReconnectPolicy(
                enabled: true,
                maxAttempts: 3,
                initialDelay: TimeSpan.FromMilliseconds(500),
                maxDelay: TimeSpan.FromMilliseconds(2000),
                backoffMultiplier: 2.0);

            // Wire pipeline so the client arms receive (needed to detect socket close)
            var pipeline = new DuneClient.DuneClientPipeline();
            _client.Pipeline = pipeline;

            // Capture all state transitions
            var stateTransitions = new System.Collections.Generic.List<ConnectionState>();
            _client.StateChanged += state =>
            {
                stateTransitions.Add(state);
                Console.WriteLine($"[RECONNECT-TEST] State transition: {state}");
            };

            // Capture disconnect events
            var disconnectEvents = new System.Collections.Generic.List<DisconnectReason>();
            _client.PeerDisconnected += reason =>
            {
                disconnectEvents.Add(reason);
                Console.WriteLine($"[RECONNECT-TEST] PeerDisconnected: {reason}");
            };

            // Capture peer connected events (initial + potential reconnect)
            var connectEvents = new System.Collections.Generic.List<IManagedPeer>();
            _client.PeerConnected += peer =>
            {
                connectEvents.Add(peer);
                Console.WriteLine($"[RECONNECT-TEST] PeerConnected: {peer.PeerId}");
            };

            // ── Act: Connect ──
            _client.Connect("127.0.0.1", _port);

            // Wait for connection
            var connected = new TaskCompletionSource<IManagedPeer>();
            _client.PeerConnected += peer => connected.TrySetResult(peer);

            var connTask = await Task.WhenAny(connected.Task, Task.Delay(TimeSpan.FromSeconds(5)));
            Assert.True(connTask == connected.Task, "Client failed to connect initially");
            var initialPeer = await connected.Task;
            Assert.NotNull(initialPeer);

            Console.WriteLine($"[RECONNECT-TEST] Initial connection established. State: {_client.State}");
            Console.WriteLine($"[RECONNECT-TEST] State transitions so far: {string.Join(" → ", stateTransitions)}");

            // Small delay to ensure receive is armed
            await Task.Delay(200);

            // ── Act: Stop the server (simulates mid-session disconnect) ──
            Console.WriteLine("[RECONNECT-TEST] Stopping server...");
            try { _server.Stop(); } catch { }
            try { _server.Dispose(); } catch { }
            _server = null;

            // Wait for the client to detect the disconnect
            await Task.Delay(1000);

            Console.WriteLine($"[RECONNECT-TEST] After server stop — State: {_client.State}");
            Console.WriteLine($"[RECONNECT-TEST] State transitions: {string.Join(" → ", stateTransitions)}");
            Console.WriteLine($"[RECONNECT-TEST] Disconnect events: {disconnectEvents.Count}");
            Console.WriteLine($"[RECONNECT-TEST] Connect events: {connectEvents.Count}");

            // ── Assert: Client should have reconnected (or be attempting) ──
            // The OnDisconnected callback sets State = Reconnecting, then immediately calls Connect()
            // which sets State = Connecting. By the time we check (after 1s delay), the state is:
            // - Connected: the reconnect succeeded quickly (old listen socket still open)
            // - Connecting: reconnect attempt is in flight
            // - Reconnecting: waiting for retry delay
            // All three are valid — the key is that the client did NOT stay Disconnected.
            Assert.True(
                _client.State == ConnectionState.Connected ||
                _client.State == ConnectionState.Reconnecting ||
                _client.State == ConnectionState.Connecting,
                $"Expected reconnection to be triggered, got: {_client.State}. " +
                $"State history: {string.Join(" → ", stateTransitions)}");

            // Record state transitions for inspection
            Console.WriteLine($"[RECONNECT-TEST] Full state history: {string.Join(" → ", stateTransitions)}");
            Console.WriteLine($"[RECONNECT-TEST] Disconnect events count: {disconnectEvents.Count}");
            Console.WriteLine($"[RECONNECT-TEST] Connect events count (initial + reconnects): {connectEvents.Count}");

            // Cleanup
            await AsyncDispose();
        }

        /// <summary>
        /// Full reconnection cycle: connect → server stops → server restarts on same port.
        /// Verifies that the client re-establishes the connection after an unexpected disconnect.
        /// </summary>
        [Fact(Timeout = 60000)]
        public async Task E2E_MidSessionDisconnect_ReconnectAfterServerRestart_FullCycleAsync()
        {
            // ── Phase 1: Connect ──
            _server = new DemoServer.DemoServer();
            _server.StartListening("127.0.0.1", _port);
            _server.StartPipeline();

            var registry = new PacketRegistry();
            registry.RegisterHandler<PongResponse>(0x0002, null!, _ => (pong) => { });

            _client = new ClientType(registry);
            _client.ReconnectPolicy = new ReconnectPolicy(
                enabled: true,
                maxAttempts: 10,
                initialDelay: TimeSpan.FromMilliseconds(1000),
                maxDelay: TimeSpan.FromSeconds(3),
                backoffMultiplier: 2.0);

            var pipeline = new DuneClient.DuneClientPipeline();
            _client.Pipeline = pipeline;

            var stateTransitions = new System.Collections.Generic.List<ConnectionState>();
            _client.StateChanged += state => stateTransitions.Add(state);

            var connected = new TaskCompletionSource<IManagedPeer>();
            _client.PeerConnected += peer => connected.TrySetResult(peer);

            _client.Connect("127.0.0.1", _port);

            var connTask = await Task.WhenAny(connected.Task, Task.Delay(TimeSpan.FromSeconds(5)));
            Assert.True(connTask == connected.Task, "Client failed to connect initially");

            await Task.Delay(200);
            Console.WriteLine($"[FULL-CYCLE] Phase 1 done. State: {_client.State}");

            // ── Phase 2: Stop server (simulates disconnect) ──
            try { _server.Stop(); } catch { }
            try { _server.Dispose(); } catch { }
            _server = null;

            // Wait for the client to detect the disconnect and for the FIRST reconnect
            // attempt to fail (no server listening). With initialDelay=1000ms, the first
            // reconnect attempt fires immediately from OnDisconnected, fails, and then
            // the retry delay kicks in. Wait 2s to ensure at least one retry cycle completes.
            await Task.Delay(2000);
            Console.WriteLine($"[FULL-CYCLE] Phase 2 done (server stopped, reconnect failed). State: {_client.State}");

            // ── Phase 3: Restart server on the same port ──
            _server = new DemoServer.DemoServer();
            _server.StartListening("127.0.0.1", _port);
            _server.StartPipeline();

            // Give the server time to fully initialize
            await Task.Delay(500);
            Console.WriteLine($"[FULL-CYCLE] Phase 3 done (server restarted). State: {_client.State}");

            // ── Phase 4: Wait for reconnection using polling ──
            // The next retry from OnConnectFailed should hit while the server is listening.
            var reconnectTimeout = TimeSpan.FromSeconds(15);
            var stopwatch = System.Diagnostics.Stopwatch.StartNew();
            while (stopwatch.Elapsed < reconnectTimeout)
            {
                if (_client.State == ConnectionState.Connected)
                    break;
                await Task.Delay(200);
            }

            Console.WriteLine($"[FULL-CYCLE] Phase 4 done. State: {_client.State}");
            Console.WriteLine($"[FULL-CYCLE] State transitions: {string.Join(" → ", stateTransitions)}");

            // ── Assert ──
            Assert.True(_client.State == ConnectionState.Connected,
                $"Client should reconnect after server restart. Final state: {_client.State}. State history: {string.Join(" → ", stateTransitions)}");

            // Verify the reconnection path included the expected states
            Assert.True(stateTransitions.Contains(ConnectionState.Reconnecting),
                $"State history should include Reconnecting. History: {string.Join(" → ", stateTransitions)}");

            // Cleanup
            await AsyncDispose();
        }

        /// <summary>
        /// Demonstrates FailedInitial state: OnConnectFailed called without Connect() setting an address.
        /// Uses reflection to trigger OnConnectFailed, same as the infrastructure unit test.
        /// </summary>
        [Fact(Timeout = 30000)]
        public async Task E2E_ConnectionState_FailedInitial()
        {
            // Arrange: Create client, do NOT call Connect()
            var registry = new PacketRegistry();
            registry.RegisterHandler<PongResponse>(0x0002, null!, _ => (pong) => { });

            _client = new ClientType(registry);
            _client.ReconnectPolicy = new ReconnectPolicy(enabled: false);

            // Capture state transitions
            var stateHistory = new System.Collections.Generic.List<ConnectionState>();
            _client.StateChanged += state => stateHistory.Add(state);

            // Assert: Initial state is Disconnected
            Assert.Equal(ConnectionState.Disconnected, _client.State);
            Assert.Empty(stateHistory);

            // Act: Trigger OnConnectFailed via reflection without calling Connect()
            var method = typeof(ClientType).GetMethod("OnConnectFailed",
                System.Reflection.BindingFlags.NonPublic | System.Reflection.BindingFlags.Instance);
            method!.Invoke(_client, new object[] { System.Net.Sockets.SocketError.TimedOut });

            // Assert: State is FailedInitial (no address was set by Connect())
            Assert.Equal(ConnectionState.FailedInitial, _client.State);
            Assert.Single(stateHistory);
            Assert.Equal(ConnectionState.FailedInitial, stateHistory[0]);

            // Cleanup
            await AsyncDispose();
        }

        /// <summary>
        /// Demonstrates the Reconnecting state with reconnect enabled and no server available.
        /// Connects to a dead port with reconnect enabled, verifies the client enters Reconnecting
        /// and keeps retrying. Then disconnects to stop the loop.
        ///
        /// FailedMaxRetries with reconnect enabled is not demonstrated here because _reconnectAttempts
        /// resets to 0 on each Connect() call, creating a persistent retry loop.
        /// FailedMaxRetries is demonstrated by E2E_DisconnectReason_ProtocolErrorOnFailedConnect
        /// (reconnect disabled) in E2EPingPongTests.
        /// </summary>
        [Fact(Timeout = 30000)]
        public async Task E2E_ConnectionState_ReconnectingOnFailedConnect()
        {
            // Arrange: Create client with reconnect enabled, short delays
            var registry = new PacketRegistry();
            registry.RegisterHandler<PongResponse>(0x0002, null!, _ => (pong) => { });

            _client = new ClientType(registry);
            _client.ReconnectPolicy = new ReconnectPolicy(
                enabled: true,
                maxAttempts: 3,
                initialDelay: TimeSpan.FromMilliseconds(200),
                maxDelay: TimeSpan.FromMilliseconds(500),
                backoffMultiplier: 1.5);

            var pipeline = new DuneClient.DuneClientPipeline();
            _client.Pipeline = pipeline;

            // Capture all state transitions
            var stateHistory = new System.Collections.Generic.List<ConnectionState>();
            _client.StateChanged += state => stateHistory.Add(state);

            // Capture disconnect events
            var disconnectCount = 0;
            _client.PeerDisconnected += _ => Interlocked.Increment(ref disconnectCount);

            // Act: Connect to a port with no server listening
            _client.Connect("127.0.0.1", _port);

            // Wait for a few retry cycles to build up (200ms initial + backoff)
            await Task.Delay(1500);

            // Stop the reconnect loop by disposing (sets _disposed flag that OnConnectFailed checks)
            // Disconnect() alone races with OnConnectFailed which can overwrite the state
            _client.Dispose();

            // Assert: State history contains Connecting and Reconnecting (retry loop was active)
            Assert.Contains(ConnectionState.Connecting, stateHistory);
            Assert.Contains(ConnectionState.Reconnecting, stateHistory);

            // Assert: Reconnecting appeared multiple times (retry loop)
            var reconnectingCount = stateHistory.Count(s => s == ConnectionState.Reconnecting);
            Assert.True(reconnectingCount >= 2,
                $"Expected multiple Reconnecting states (got {reconnectingCount}). History: {string.Join(" → ", stateHistory)}");

            // Assert: PeerDisconnected fired for each failed attempt
            Assert.True(disconnectCount >= 2,
                $"Expected multiple disconnect events (got {disconnectCount})");

            // Cleanup
            try { await _client.DisposeAsync().ConfigureAwait(false); } catch { }
            await AsyncDispose();
        }
    }
}
