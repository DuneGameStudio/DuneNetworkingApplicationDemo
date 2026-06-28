using System;
using System.Net.Sockets;
using System.Threading;
using DuneApplication.Peer;
using DuneApplication.Peer.Interfaces;
using DuneApplication.RequestResponse;
using DuneApplication.RequestResponse.Interfaces;
using DunePresentation.Packet;
using DunePresentation.Packet.Interfaces;
using DemoPackets;
using ClientType = DuneClient.DuneClient;

namespace DemoClient
{
    /// <summary>
    /// Demo client demonstrating connection management, request/response correlation,
    /// and exponential-backoff reconnection.
    /// </summary>
    /// <remarks>
    /// <para>
    /// Connects to the demo server and sends periodic <see cref="PingRequest"/> packets
    /// using the <see cref="RequestCorrelator"/> for request/response matching.
    /// </para>
    /// <para>
    /// Registers <see cref="PongResponse"/> and <see cref="EchoPacket"/> handlers
    /// in the packet registry so incoming packets can be deserialized.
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
        private readonly object _sendLock;
        private int _pingCount;
        private const int MaxPings = 10;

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

            _client = new ClientType(registry);
            _cts = new CancellationTokenSource();
            _sendLock = new object();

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

            // Periodic ping send
            _sendTimer = new Timer(SendPingTimer, null,
                TimeSpan.FromSeconds(2), TimeSpan.FromSeconds(10000));

            Log("Connecting to " + address + ":" + port);
            _client.Connect(address, port);
        }

        /// <summary>Handles <see cref="EchoPacket"/> messages from the server.</summary>
        void HandleEcho(EchoPacket echo)
        {
            Log("ECHO: \"" + echo.Text + "\"");
        }

        /// <summary>Processes expired correlation requests on a timer tick.</summary>
        void ProcessTimeouts(object? state)
        {
            if (Volatile.Read(ref _disposed) == 1 || _correlator == null)
                return;
            _correlator.ProcessTimeouts(DateTimeOffset.UtcNow);
        }

        /// <summary>Timer callback that triggers ping sending.</summary>
        void SendPingTimer(object? state)
        {
            SendPing();
        }

        /// <summary>
        /// Handles a peer connection event: sets up the <see cref="RequestCorrelator"/>
        /// and wires the receive callback to correlate responses.
        /// </summary>
        void OnPeerConnected(IManagedPeer managedPeer)
        {
            Log("Peer connected, setting up correlator");

            var peer = managedPeer.Peer;
            var transport = peer.Connection.Transport;

            // Dispose previous correlator (from prior connection/reconnect) to prevent leak
            _correlator?.Dispose();
            _correlator = new RequestCorrelator(peer, new CorrelationStrategy());
            _correlator.RegisterCorrelation<PingRequest, PongResponse>();
            _correlator.OnRequestTimeout += OnTimeout;

            // Wire connection loss to fail pending requests
            peer.Connection.OnDisconnected += () =>
            {
                if (_correlator != null)
                    _correlator.OnConnectionLost();
            };

            // Wire receive callback: decrypt/deserialize → feed correlator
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
                {
                    _correlator?.OnResponse(correlated);
                }
                // Re-arm receive if still connected
                if (peer.IsConnected)
                    transport.ReceiveAsync();
            };

            transport.OnPacketReceiveFailed += (t, error) =>
            {
                if (error == DuneTransport.Transport.TransportError.SocketDisconnected)
                {
                    _correlator?.OnConnectionLost();
                }
            };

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
                var ping = new PingRequest { Text = "Ping " + _pingCount };
                Log("Sending #" + _pingCount + ": \"" + ping.Text + "\"");

                _correlator.SendRequest<PingRequest, PongResponse>(ping, TimeSpan.FromSeconds(5), result =>
                {
                    if (result.Success)
                    {
                        var pong = result.Response;
                        var latency = result.Elapsed.TotalMilliseconds.ToString("F1");
                        Log("Received: \"" + pong!.Text + "\" (latency: " + latency + "ms)");
                    }
                    else
                    {
                        Log("Request failed: " + result.FailureReason);
                    }
                });
            }
        }

        /// <summary>Logs a correlation timeout event.</summary>
        void OnTimeout(CorrelationRequest request)
        {
            Log("Timeout: " + request.CorrelationId);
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
            _correlator?.Dispose();
            _client.Dispose();
            _cts.Dispose();
        }

        /// <summary>Prints a timestamped log line to the console.</summary>
        static void Log(string message)
        {
            var ts = DateTime.UtcNow.ToString("HH:mm:ss.fff");
            Console.WriteLine($"[CLIENT {ts}] {message}");
        }
    }
}