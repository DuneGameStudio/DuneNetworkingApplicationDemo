using System;
using System.Collections.Generic;
using System.Net.Sockets;
using System.Threading;
using DuneApplication.Peer;
using DuneApplication.Peer.Interfaces;
using DuneApplication.RequestResponse;
using DuneApplication.RequestResponse.Interfaces;
using DunePresentation.Packet;
using DunePresentation.Packet.Interfaces;
using DuneTransport.Transport;
using DemoPackets;
using ClientType = DuneClient.DuneClient;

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
    /// <b>Limitation:</b> DuneClient constructs its own PeerClient without an encryptor
    /// factory parameter, so client-side encryption is not possible through the
    /// infrastructure DuneClient.
    /// </para>
    /// </remarks>
    public sealed class DuneClientDemo : IDisposable
    {
        private readonly ClientType _client;
        private volatile RequestCorrelator? _correlator;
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
        private const int PingTimerIntervalSeconds = 10000;
        private const int SessionTimerInitialDelaySeconds = 8;
        private const int SessionTimerIntervalSeconds = 10000;

        /// <summary>
        /// Creates a new demo client configured to connect to the specified endpoint.
        /// </summary>
        /// <param name="address">Server IP address.</param>
        /// <param name="port">Server port.</param>
        public DuneClientDemo(string address, int port)
        {
            // Build a registry that knows how to deserialize incoming packet types
            var registry = new PacketRegistry();
            registry.RegisterHandler<PongResponse>(0x0002, _ => { });
            registry.RegisterHandler<EchoPacket>(0x0003, HandleEcho);
            registry.RegisterHandler<LoginResponse>(0x0005, _ => { });
            registry.RegisterHandler<BroadcastMessage>(0x0007, HandleBroadcast);

            _client = new ClientType(registry);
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

        /// <summary>Handles <see cref="EchoPacket"/> messages from the server.</summary>
        void HandleEcho(EchoPacket echo)
        {
            Log("ECHO: \"" + echo.Text + "\"");
        }

        /// <summary>Handles <see cref="BroadcastMessage"/> from other peers.</summary>
        void HandleBroadcast(BroadcastMessage msg)
        {
            Log("BROADCAST [" + msg.Channel + "]: " + msg.Text);
        }

        /// <summary>Processes expired correlation requests on a timer tick.</summary>
        void ProcessTimeouts(object? state)
        {
            if (Volatile.Read(ref _disposed) == 1 || _correlator == null)
                return;
            _correlator.ProcessTimeouts(DateTimeOffset.UtcNow);

            // Log pending request count for visibility
            int pending = _correlator.PendingRequests.Count;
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
            if (Volatile.Read(ref _disposed) == 1 || _correlator == null || !_loggedIn)
            {
                Log("Skipping session commands (not logged in or disposed)");
                _sessionTimer.Change(Timeout.Infinite, Timeout.Infinite);
                return;
            }

            lock (_sendLock)
            {
                // Create a session
                SendCorrelated<SessionCommand, PongResponse>(
                    new SessionCommand { Command = "create", SessionName = "room-" + _username },
                    TimeSpan.FromSeconds(5),
                    result => Log("CREATE session: " + (result.Success ? result.Response!.Text : result.FailureReason)));

                // Join it
                SendCorrelated<SessionCommand, PongResponse>(
                    new SessionCommand { Command = "join", SessionName = "room-" + _username },
                    TimeSpan.FromSeconds(5),
                    result => Log("JOIN session: " + (result.Success ? result.Response!.Text : result.FailureReason)));

                // List sessions
                SendCorrelated<SessionCommand, PongResponse>(
                    new SessionCommand { Command = "list", SessionName = "", TargetPeerName = "" },
                    TimeSpan.FromSeconds(5),
                    result => Log("LIST sessions: " + (result.Success ? result.Response!.Text : result.FailureReason)));

                // Leave it
                SendCorrelated<SessionCommand, PongResponse>(
                    new SessionCommand { Command = "leave", SessionName = "", TargetPeerName = "" },
                    TimeSpan.FromSeconds(5),
                    result => Log("LEAVE session: " + (result.Success ? result.Response!.Text : result.FailureReason)));

                // Destroy it
                SendCorrelated<SessionCommand, PongResponse>(
                    new SessionCommand { Command = "destroy", SessionName = "room-" + _username },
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

                Log("Pending before cancel: " + _correlator!.PendingRequests.Count);
                _correlator.ClearPendingRequests();
                Log("Pending after clear: " + _correlator.PendingRequests.Count);

                _sessionTimer.Change(Timeout.Infinite, Timeout.Infinite);
            }
        }

        /// <summary>Helper to send a correlated request through the correlator.</summary>
        void SendCorrelated<TReq, TRes>(TReq request, TimeSpan timeout, Action<CorrelationResult<TRes>> callback)
            where TReq : class, ICorrelatedPacket, IPacket
            where TRes : class, ICorrelatedPacket
        {
            if (_correlator == null) return;
            _correlator.SendRequest<TReq, TRes>(request, timeout, callback);
        }

        /// <summary>
        /// Handles a peer connection event: sets up the <see cref="RequestCorrelator"/>,
        /// wires all transport and peer events, and sends a login request.
        /// </summary>
        /// <remarks>
        /// <para>
        /// Wires the full set of transport events:
        /// <list type="bullet">
        ///   <item><c>OnPacketReceived</c> -- decrypt/deserialize, feed correlator</item>
        ///   <item><c>OnPacketReceiveFailed</c> -- log error, fail pending on disconnect</item>
        ///   <item><c>OnPacketSent</c> -- increment sent counter (new)</item>
        ///   <item><c>OnPacketSendFailed</c> -- increment send-fail counter, release segment (new)</item>
        /// </list>
        /// </para>
        /// <para>
        /// Wires peer events:
        /// <list type="bullet">
        ///   <item><c>OnSerializeFailed</c> -- increment serialize-fail counter (new)</item>
        ///   <item><c>OnDeserializeFailed</c> -- increment deserialize-fail counter (new)</item>
        /// </list>
        /// </para>
        /// </remarks>
        void OnPeerConnected(IManagedPeer managedPeer)
        {
            Log("Peer connected, setting up correlator");

            var peer = managedPeer.Peer;
            var transport = peer.Connection.Transport;

            // Dispose previous correlator (from prior connection/reconnect) to prevent leak
            _correlator?.Dispose();
            _correlator = new RequestCorrelator(peer, new CorrelationStrategy());
            _correlator.RegisterCorrelation<PingRequest, PongResponse>();
            _correlator.RegisterCorrelation<LoginRequest, LoginResponse>();
            _correlator.RegisterCorrelation<SessionCommand, PongResponse>();
            _correlator.OnRequestTimeout += req => Log("Timeout: " + req.CorrelationId);

            // Wire connection loss to fail pending requests
            peer.Connection.OnDisconnected += () =>
            {
                _correlator?.OnConnectionLost();
            };

            // Wire receive callback: decrypt/deserialize -> feed correlator
            transport.OnPacketReceived += (t, args, segment) =>
            {
                // Peer may have been disconnected/disposed between receive and callback
                if (!peer.IsConnected)
                {
                    segment.Release();
                    return;
                }

                var result = peer.DecryptAndDeserialize(segment);
                if (result.HasValue && result.Value.Packet is ICorrelatedPacket correlated)
                    _correlator?.OnResponse(correlated);

                // Re-arm receive if still connected
                if (peer.IsConnected)
                    transport.ReceiveAsync();
            };

            transport.OnPacketReceiveFailed += (t, error) =>
            {
                Log("Receive failed: " + error);
                if (error == TransportError.SocketDisconnected)
                    _correlator?.OnConnectionLost();
            };

            // ── NEW: Wire previously missing transport events ──

            transport.OnPacketSent += _ =>
            {
                Interlocked.Increment(ref _packetSentCount);
                Log("Packet sent (total: " + Volatile.Read(ref _packetSentCount) + ")");
            };

            transport.OnPacketSendFailed += (t, segment, error) =>
            {
                Interlocked.Increment(ref _packetSendFailCount);
                Log("Send failed: " + error + " (total: " + Volatile.Read(ref _packetSendFailCount) + ")");
                segment.Release();
            };

            // ── NEW: Wire previously missing peer events ──

            peer.OnSerializeFailed += err =>
            {
                Interlocked.Increment(ref _serializeFailCount);
                Log("Serialize failed: " + err + " (total: " + Volatile.Read(ref _serializeFailCount) + ")");
            };

            peer.OnDeserializeFailed += err =>
            {
                Interlocked.Increment(ref _deserializeFailCount);
                Log("Deserialize failed: " + err + " (total: " + Volatile.Read(ref _deserializeFailCount) + ")");
            };

            // ── Send login first, then proceed with pings/session commands ──
            var login = new LoginRequest { Username = _username, AuthToken = "demo-token" };
            _correlator.SendRequest<LoginRequest, LoginResponse>(login, TimeSpan.FromSeconds(5), result =>
            {
                if (result.Success && result.Response!.Accepted)
                {
                    _loggedIn = true;
                    managedPeer.Metadata["Username"] = _username;
                    Log("Login accepted: " + result.Response.Message);
                }
                else
                {
                    Log("Login failed: " + (result.Success ? result.Response!.Message : result.FailureReason));
                }
            });

            // Arm initial receive
            transport.ReceiveAsync();
        }

        /// <summary>
        /// Sends a ping request with a 5-second timeout.
        /// Guards against concurrent sends via <see cref="_sendLock"/>.
        /// </summary>
        void SendPing()
        {
            lock (_sendLock)
            {
                if (Volatile.Read(ref _disposed) == 1 || _correlator == null || _client.CurrentPeer == null)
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

                _correlator.SendRequest<PingRequest, PongResponse>(ping, TimeSpan.FromSeconds(5), result =>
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
        void OnPeerDisconnected(SocketError error)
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
            _correlator?.Dispose();
            _client.Dispose();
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
