using System;
using System.Net.Sockets;
using System.Threading;
using System.Threading.Tasks;
using DuneApplication.Peer;
using DuneApplication.Peer.Interfaces;
using DuneApplication.RequestResponse;
using DuneApplication.RequestResponse.Interfaces;
using DunePresentation.Encryption.Interface;
using DunePresentation.Packet;
using DunePresentation.Packet.Interfaces;
using DuneTransport.BufferManager;
using DuneTransport.Transport;
using DuneTransport.Transport.Interface;
using DemoPackets;
using ClientType = DuneClient.DuneClient;
using PipelineType = DuneClient.DuneClientPipeline;

namespace DemoClient
{
    /// <summary>
    /// Demo client demonstrating connection management, request/response correlation,
    /// login flow, session commands, and full transport/peer event wiring.
    /// </summary>
    /// <remarks>
    /// <para>
    /// Connects to the demo server and sends periodic <see cref="PingRequest"/> packets
    /// using the <see cref="RequestCorrelator"/> for request/response matching.
    /// </para>
    /// <para>
    /// On connect, sends a <see cref="LoginRequest"/> and waits for a <see cref="LoginResponse"/>
    /// before proceeding. After successful login, runs session management commands
    /// (create, join, list, leave, destroy) via <see cref="SessionCommand"/>.
    /// </para>
    /// <para>
    /// Registers handlers for <see cref="PongResponse"/>, <see cref="EchoPacket"/>,
    /// <see cref="LoginResponse"/>, and <see cref="BroadcastMessage"/> in the packet registry.
    /// </para>
    /// <para>
    /// Wires all transport events: <c>OnPacketSent</c>, <c>OnPacketSendFailed</c>,
    /// <c>OnPacketReceived</c>, and <c>OnPacketReceiveFailed</c>. Also wires
    /// peer events: <c>OnSerializeFailed</c> and <c>OnDeserializeFailed</c>.
    /// </para>
    /// <para>
    /// Demonstrates <see cref="RequestCorrelator.ClearPendingRequests"/> and
    /// <see cref="RequestCorrelator.PendingRequests"/> introspection.
    /// </para>
    /// <para>
    /// Accepts an optional <c>encryptorFactory</c> for client-side encryption.
    /// When provided, the factory is invoked once per connection to produce
    /// an <see cref="IPacketEncryptor"/> instance (e.g., <see cref="XorEncryptor"/>).
    /// </para>
    /// </remarks>
    public sealed class DuneClientDemo : IDisposable, IAsyncDisposable
    {
        private readonly ClientType _client;
        private readonly PipelineType _pipeline;
        private readonly CancellationTokenSource _cts;
        private int _disposed;
        private readonly Timer _timeoutTimer;
        private readonly Timer _sendTimer;
        private readonly Timer _sessionTimer;
        private readonly object _sendLock;
        private int _pingCount;
        private volatile bool _loggedIn;
        private string _username;
        private int _packetSentCount;
        private int _packetSendFailCount;
        private int _serializeFailCount;
        private int _deserializeFailCount;
        private const int MaxPings = 10;
        private const int UsernameSuffixMin = 1000;
        private const int UsernameSuffixMax = 9999;
        private const int PingTimerInitialDelaySeconds = 3;
        private const int PingTimerIntervalSeconds = 10;
        private const int SessionTimerInitialDelaySeconds = 8;
        private const int SessionTimerIntervalSeconds = 10;

        /// <summary>
        /// Creates a new demo client configured to connect to the specified endpoint.
        /// </summary>
        /// <param name="address">Server IP address.</param>
        /// <param name="port">Server port.</param>
        /// <param name="encryptorFactory">Optional factory for per-connection encryption (e.g., XorEncryptor for --encrypt).</param>
        /// <param name="correlationStrategyFactory">Optional factory for per-connection correlation strategy.</param>
        public DuneClientDemo(string address, int port, Func<IPacketEncryptor>? encryptorFactory = null, Func<ICorrelationStrategy>? correlationStrategyFactory = null)
        {
            // Build a registry that knows how to deserialize incoming packet types
            // Handlers are no-ops: DuneClientPipeline.PacketHandler routes packets instead
            var registry = new PacketRegistry();
            registry.RegisterHandler<PongResponse>(0x0002, null!, _ => (pong) => { });
            registry.RegisterHandler<EchoPacket>(0x0003, null!, _ => (echo) => { });
            registry.RegisterHandler<LoginResponse>(0x0005, null!, _ => (login) => { });
            registry.RegisterHandler<BroadcastMessage>(0x0007, null!, _ => (bc) => { });

            _client = new ClientType(registry, encryptorFactory, correlationStrategyFactory);

            // Set up client receive pipeline (Receive + Process threads)
            // Replaces manual OnPacketReceived wiring, decrypt/deserialize, and re-arming
            _pipeline = new PipelineType();
            _pipeline.PacketHandler = packet =>
            {
                // Route correlated packets to DuneClient's correlator, others to demo handlers
                if (packet is ICorrelatedPacket correlated && _client.Correlator != null)
                {
                    _client.Correlator.OnResponse(correlated);
                }
                else if (packet is EchoPacket echo)
                {
                    Log("ECHO: \"" + echo.Text + "\"");
                }
                else if (packet is BroadcastMessage msg)
                {
                    Log("BROADCAST [" + msg.Channel + "]: " + msg.Text);
                }
            };
            _client.Pipeline = _pipeline;

            _cts = new CancellationTokenSource();
            _sendLock = new object();
            _username = "player" + Random.Shared.Next(UsernameSuffixMin, UsernameSuffixMax);

            // Enable reconnection with exponential backoff
            _client.ReconnectPolicy = new ReconnectPolicy(
                enabled: true,
                maxAttempts: 5,
                initialDelay: TimeSpan.FromSeconds(1),
                maxDelay: TimeSpan.FromSeconds(10),
                backoffMultiplier: 2.0);

            // Wire events
            _client.StateChanged += OnStateChanged;
            _client.PeerConnected += OnPeerConnected;
            _client.PeerDisconnected += OnPeerDisconnected;

            // Periodic timeout processing for the correlator
            _timeoutTimer = new Timer(ProcessTimeouts, null,
                TimeSpan.FromSeconds(1), TimeSpan.FromSeconds(1));

            // Periodic ping send (delayed to allow login to complete first)
            _sendTimer = new Timer(SendPingTimer, null,
                TimeSpan.FromSeconds(PingTimerInitialDelaySeconds), TimeSpan.FromSeconds(PingTimerIntervalSeconds));

            // Session commands timer -- run after login, then one-shot
            _sessionTimer = new Timer(RunSessionCommands, null,
                TimeSpan.FromSeconds(SessionTimerInitialDelaySeconds), TimeSpan.FromSeconds(SessionTimerIntervalSeconds));

            Log("Connecting as '" + _username + "' to " + address + ":" + port);
            _client.Connect(address, port);
        }

        /// <summary>Processes expired correlation requests on a timer tick.</summary>
        void ProcessTimeouts(object? state)
        {
            if (Volatile.Read(ref _disposed) == 1) return;
            var correlator = _client.Correlator;
            if (correlator == null) return;
            correlator.ProcessTimeouts(DateTimeOffset.UtcNow);

            // Log pending request count for visibility
            int pending = correlator.PendingCount;
            if (pending > 0)
                Log("Pending requests: " + pending);
        }

        /// <summary>Timer callback that triggers ping sending.</summary>
        void SendPingTimer(object? state)
        {
            SendPing();
        }

        /// <summary>
        /// Runs session management commands after login: create, join, list, leave, destroy.
        /// Then demonstrates CancelRequest / ClearPendingRequests / PendingRequests.
        /// </summary>
        void RunSessionCommands(object? state)
        {
            var correlator = _client.Correlator;
            if (Volatile.Read(ref _disposed) == 1 || correlator == null || !_loggedIn)
            {
                Log("Skipping session commands (not logged in or disposed)");
                _sessionTimer.Change(Timeout.Infinite, Timeout.Infinite);
                return;
            }

            lock (_sendLock)
            {
                // Create two sessions
                SendCorrelated<SessionCommand, PongResponse>(
                    new SessionCommand { Command = "create", SessionName = "room-" + _username },
                    TimeSpan.FromSeconds(5),
                    result => Log("CREATE session: " + (result.Success ? result.Response!.Text : result.FailureReason)));

                SendCorrelated<SessionCommand, PongResponse>(
                    new SessionCommand { Command = "create", SessionName = "room2-" + _username },
                    TimeSpan.FromSeconds(5),
                    result => Log("CREATE session: " + (result.Success ? result.Response!.Text : result.FailureReason)));

                // Join first session
                SendCorrelated<SessionCommand, PongResponse>(
                    new SessionCommand { Command = "join", SessionName = "room-" + _username },
                    TimeSpan.FromSeconds(5),
                    result => Log("JOIN session: " + (result.Success ? result.Response!.Text : result.FailureReason)));

                // Move to second session
                SendCorrelated<SessionCommand, PongResponse>(
                    new SessionCommand { Command = "move", SessionName = "room2-" + _username },
                    TimeSpan.FromSeconds(5),
                    result => Log("MOVE session: " + (result.Success ? result.Response!.Text : result.FailureReason)));

                // List sessions
                SendCorrelated<SessionCommand, PongResponse>(
                    new SessionCommand { Command = "list", SessionName = "", TargetPeerName = "" },
                    TimeSpan.FromSeconds(5),
                    result => Log("LIST sessions: " + (result.Success ? result.Response!.Text : result.FailureReason)));

                // Leave
                SendCorrelated<SessionCommand, PongResponse>(
                    new SessionCommand { Command = "leave", SessionName = "", TargetPeerName = "" },
                    TimeSpan.FromSeconds(5),
                    result => Log("LEAVE session: " + (result.Success ? result.Response!.Text : result.FailureReason)));

                // Destroy both
                SendCorrelated<SessionCommand, PongResponse>(
                    new SessionCommand { Command = "destroy", SessionName = "room-" + _username },
                    TimeSpan.FromSeconds(5),
                    result => Log("DESTROY session: " + (result.Success ? result.Response!.Text : result.FailureReason)));

                SendCorrelated<SessionCommand, PongResponse>(
                    new SessionCommand { Command = "destroy", SessionName = "room2-" + _username },
                    TimeSpan.FromSeconds(5),
                    result => Log("DESTROY session: " + (result.Success ? result.Response!.Text : result.FailureReason)));

                // Demo: send multiple pings with long timeout, then cancel all pending
                SendCorrelated<PingRequest, PongResponse>(
                    new PingRequest { Text = "cancel-me-1" },
                    TimeSpan.FromSeconds(60),
                    _ => Log("cancel-me-1 completed"));
                SendCorrelated<PingRequest, PongResponse>(
                    new PingRequest { Text = "cancel-me-2" },
                    TimeSpan.FromSeconds(60),
                    _ => Log("cancel-me-2 completed"));

                Log("Pending before cancel: " + correlator.PendingCount);
                correlator.ClearPendingRequests();
                Log("Pending after clear: " + correlator.PendingCount);

                _sessionTimer.Change(Timeout.Infinite, Timeout.Infinite);
            }
        }

        /// <summary>Helper to send a correlated request through the correlator.</summary>
        void SendCorrelated<TReq, TRes>(TReq request, TimeSpan timeout, Action<CorrelationResult<TRes>> callback)
            where TReq : class, ICorrelatedPacket, IPacket
            where TRes : class, ICorrelatedPacket
        {
            var correlator = _client.Correlator;
            if (correlator == null) return;
            correlator.SendRequest<TReq, TRes>(request, timeout, callback);
        }

        /// <summary>
        /// Handles a peer connection event: registers correlations on <see cref="ClientType.Correlator"/>,
        /// wires send-side and error metrics, and sends a login request.
        /// Receive-side processing and correlator lifecycle are handled by <see cref="ClientType"/>.
        /// </summary>
        void OnPeerConnected(IManagedPeer managedPeer)
        {
            Log("Peer connected");

            var peer = managedPeer.Peer;
            var transport = peer.Connection.Transport;

            // Use DuneClient's correlator (already wired with ExternalSendCallback for
            // pipeline-integrated, ordered, single-flight sends).
            var correlator = _client.Correlator;
            if (correlator != null)
            {
                correlator.RegisterCorrelation<PingRequest, PongResponse>();
                correlator.RegisterCorrelation<LoginRequest, LoginResponse>();
                correlator.RegisterCorrelation<SessionCommand, PongResponse>();
                correlator.OnRequestTimeout += req => Log("Timeout: " + req.CorrelationId);
            }

            // Wire send metrics (receive is handled by DuneClientPipeline)
            Action<ITransport> onPacketSent = _ =>
            {
                Interlocked.Increment(ref _packetSentCount);
                Log("Packet sent (total: " + Volatile.Read(ref _packetSentCount) + ")");
            };

            Action<ITransport, Segment, TransportError> onPacketSendFailed = (t, segment, error) =>
            {
                Interlocked.Increment(ref _packetSendFailCount);
                Log("Send failed: " + error + " (total: " + Volatile.Read(ref _packetSendFailCount) + ")");
                segment.Release();
            };

            Action<PacketError> onSerializeFailed = err =>
            {
                Interlocked.Increment(ref _serializeFailCount);
                Log("Serialize failed: " + err + " (total: " + Volatile.Read(ref _serializeFailCount) + ")");
            };

            Action<PacketError> onDeserializeFailed = err =>
            {
                Interlocked.Increment(ref _deserializeFailCount);
                Log("Deserialize failed: " + err + " (total: " + Volatile.Read(ref _deserializeFailCount) + ")");
            };

            transport.OnPacketSent += onPacketSent;
            transport.OnPacketSendFailed += onPacketSendFailed;
            peer.OnSerializeFailed += onSerializeFailed;
            peer.OnDeserializeFailed += onDeserializeFailed;

            // Unwire on disconnect
            peer.Connection.OnDisconnected += () =>
            {
                transport.OnPacketSent -= onPacketSent;
                transport.OnPacketSendFailed -= onPacketSendFailed;
                peer.OnSerializeFailed -= onSerializeFailed;
                peer.OnDeserializeFailed -= onDeserializeFailed;
            };

            // Send login first, then proceed with pings/session commands
            var login = new LoginRequest { Username = _username, AuthToken = "demo-token" };
            correlator?.SendRequest<LoginRequest, LoginResponse>(login, TimeSpan.FromSeconds(5), result =>
            {
                if (result.Success && result.Response!.Accepted)
                {
                    _loggedIn = true;
                    Log("Login accepted: " + result.Response.Message);
                }
                else
                {
                    Log("Login failed: " + (result.Success ? result.Response!.Message : result.FailureReason));
                }
            });
        }

        /// <summary>
        /// Sends a ping request with a 5-second timeout.
        /// Guards against concurrent sends via <see cref="_sendLock"/>.
        /// </summary>
        void SendPing()
        {
            lock (_sendLock)
            {
                var correlator = _client.Correlator;
                if (Volatile.Read(ref _disposed) == 1 || correlator == null || _client.CurrentPeer == null)
                    return;

                if (_pingCount >= MaxPings)
                {
                    Log("Reached max pings (" + MaxPings + "), disconnecting...");
                    _sendTimer.Change(Timeout.Infinite, Timeout.Infinite); // Stop timer
                    _client.Disconnect();
                    return;
                }

                _pingCount++;
                var ping = new PingRequest { Text = "Ping " + _pingCount + " from " + _username };
                Log("Sending #" + _pingCount + ": \"" + ping.Text + "\"");

                correlator.SendRequest<PingRequest, PongResponse>(ping, TimeSpan.FromSeconds(5), result =>
                {
                    if (result.Success)
                        Log("Received: \"" + result.Response!.Text + "\" (latency: " + result.Elapsed.TotalMilliseconds.ToString("F1") + "ms)");
                    else
                        Log("Request failed: " + result.FailureReason);
                });
            }
        }

        /// <summary>Logs connection state transitions.</summary>
        void OnStateChanged(ConnectionState state)
        {
            Log("State: " + state);
        }

        /// <summary>Logs disconnection events.</summary>
        void OnPeerDisconnected(DisconnectReason error)
        {
            Log("Disconnected (error: " + error + ")");
        }

        /// <summary>Initiates a graceful shutdown.</summary>
        public void Stop()
        {
            _cts.Cancel();
        }

        /// <summary>Releases all resources. Idempotent.</summary>
        public void Dispose()
        {
            if (Interlocked.Exchange(ref _disposed, 1) == 1)
                return;

            _cts.Cancel();
            _timeoutTimer.Dispose();
            _sendTimer.Dispose();
            _sessionTimer.Dispose();
            _client.Dispose(); // DuneClient manages the correlator lifecycle
            _cts.Dispose();
        }

        /// <summary>
        /// Async disposal: gracefully drains the client pipeline and disposes all
        /// resources. Idempotent.
        /// </summary>
        public async ValueTask DisposeAsync()
        {
            if (Interlocked.Exchange(ref _disposed, 1) == 1)
                return;

            _cts.Cancel();
            _timeoutTimer.Dispose();
            _sendTimer.Dispose();
            _sessionTimer.Dispose();
            await _client.DisposeAsync().ConfigureAwait(false); // DuneClient drains pipeline gracefully
            _cts.Dispose();
        }

        /// <summary>Prints a timestamped log line to the console.</summary>
        static void Log(string message)
        {
            var ts = DateTime.UtcNow.ToString("HH:mm:ss.fff");
            Console.WriteLine("[CLIENT " + ts + "] " + message);
        }
    }
}
