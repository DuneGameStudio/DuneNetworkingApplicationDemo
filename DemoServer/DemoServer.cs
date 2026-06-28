using System;
using System.Collections.Concurrent;
using System.Threading;
using System.Threading.Channels;
using System.Threading.Tasks;
using DunePresentation.Packet;
using DunePresentation.Packet.Interfaces;
using DunePresentation.Peer;
using DunePresentation.Peer.Interfaces;
using DuneTransport.BufferManager;
using DemoPackets;

namespace DemoServer
{
    /// <summary>
    /// Demo server implementing a 5-thread channel-based pipeline.
    /// </summary>
    /// <remarks>
    /// <para>
    /// Demonstrates the library's threading model where each stage of the
    /// receive-process-send pipeline runs on an independent task communicating
    /// via <see cref="Channel{T}"/> queues:
    /// </para>
    /// <list type="number">
    ///   <item><c>Receive</c>     — arms <see cref="ITransport.ReceiveAsync"/> on each peer</item>
    ///   <item><c>Deserialize</c> — decrypts &amp; deserializes raw segments into packets</item>
    ///   <item><c>Process</c>     — invokes packet handlers (business logic)</item>
    ///   <item><c>Serialize</c>   — serializes &amp; encrypts response packets</item>
    ///   <item><c>Send</c>        — transmits serialized segments over the socket</item>
    /// </list>
    /// <para>
    /// Peer tracking via <see cref="ConcurrentDictionary{TKey,TValue}"/> demonstrates
    /// per-peer state management and safe callback-based event wiring.
    /// </para>
    /// </remarks>
    public sealed class DemoServer : IDisposable
    {
        // ── Peer tracking ──────────────────────────────────────────────

        /// <summary>Per-peer state: tracks receive-arm status for the polling receive loop.</summary>
        class PeerState
        {
            /// <summary>The underlying <see cref="IPeer"/> instance.</summary>
            public IPeer Peer;

            /// <summary>Whether <c>ReceiveAsync()</c> has been called and is pending completion.</summary>
            public volatile bool ReceiveArmed;

            /// <summary>Initializes the peer state. Use object initializer to set <see cref="Peer"/>.</summary>
            public PeerState()
            {
                Peer = null!;
            }
        }

        /// <summary>Connected peers keyed by their managed ID.</summary>
        readonly ConcurrentDictionary<Guid, PeerState> _peers;

        // ── Pipeline channels ──────────────────────────────────────────

        /// <summary>Receive → Deserialize: segment keyed by peerId for safe late lookup.</summary>
        readonly Channel<(Guid PeerId, Segment Segment)> _deserializeChannel;

        /// <summary>Deserialize → Process: deserialized packets with their peer ID.</summary>
        readonly Channel<(Guid PeerId, IPacket Packet)> _processChannel;

        /// <summary>Process → Serialize: response packets ready for serialization.</summary>
        readonly Channel<(Guid PeerId, IPacket Packet)> _serializeChannel;

        /// <summary>Serialize → Send: encrypted segments ready for transmission.</summary>
        readonly Channel<(Guid PeerId, Segment Segment, int PacketSize)> _sendChannel;

        // ── Server ─────────────────────────────────────────────────────

        readonly PeerServer _peerServer;

        // ── Lifecycle ──────────────────────────────────────────────────

        readonly CancellationTokenSource _cts;
        int _stopped;
        int _disposed;
        int _peerCount;

        // ── Metrics (thread-safe counters) ─────────────────────────────

        long _packetsReceived;
        long _packetsSent;
        long _packetsProcessed;
        long _errors;

        /// <summary>Gets the total number of packets received since startup.</summary>
        long PacketsReceived => Volatile.Read(ref _packetsReceived);

        /// <summary>Gets the total number of packets sent since startup.</summary>
        long PacketsSent => Volatile.Read(ref _packetsSent);

        /// <summary>Gets the total number of packets processed by handlers since startup.</summary>
        long PacketsProcessed => Volatile.Read(ref _packetsProcessed);

        /// <summary>Gets the total number of errors encountered since startup.</summary>
        long Errors => Volatile.Read(ref _errors);

        // ═══════════════════════════════════════════════════════════════
        //  CONSTRUCTION
        // ═══════════════════════════════════════════════════════════════

        /// <summary>
        /// Creates a new demo server with packet handlers registered for
        /// <see cref="PingRequest"/>, <see cref="PongResponse"/>, and <see cref="EchoPacket"/>.
        /// </summary>
        public DemoServer()
        {
            _peers = new ConcurrentDictionary<Guid, PeerState>();
            _cts = new CancellationTokenSource();

            // Unbounded channels — no backpressure in the demo
            _deserializeChannel = Channel.CreateUnbounded<(Guid, Segment)>();
            _processChannel = Channel.CreateUnbounded<(Guid, IPacket)>();
            _serializeChannel = Channel.CreateUnbounded<(Guid, IPacket)>();
            _sendChannel = Channel.CreateUnbounded<(Guid, Segment, int)>();

            // Build PacketRegistry — the handler delegate is a no-op (the process thread does type dispatch),
            // but it must be registered so the registry recognizes the packet ID during deserialization.
            var registry = new PacketRegistry();
            registry.RegisterHandler<PingRequest>(0x0001, _ => { });
            registry.RegisterHandler<PongResponse>(0x0002, _ => { });
            registry.RegisterHandler<EchoPacket>(0x0003, _ => { });

            // Create PeerServer (no encryption for the demo)
            _peerServer = new PeerServer(registry);

            // Wire OnPeerConnected → wrap, store, wire transport events
            _peerServer.OnPeerConnected += OnPeerConnected;
            _peerServer.OnAcceptFailed += (error) =>
                Log("Accept failed: " + error);
        }

        // ═══════════════════════════════════════════════════════════════
        //  CONNECTION HANDLING
        // ═══════════════════════════════════════════════════════════════

        /// <summary>
        /// Handles a newly accepted peer: wraps in <see cref="PeerState"/>,
        /// wires transport event callbacks, and arms the initial receive.
        /// </summary>
        /// <remarks>
        /// All callbacks capture <c>peerId</c> (a value) and look up the peer from
        /// <see cref="_peers"/> at execution time. If the peer has been removed
        /// (disconnected), the callback exits early — no stale reference dereference.
        /// </remarks>
        void OnPeerConnected(IPeer peer)
        {
            var peerId = Guid.NewGuid();
            _peers[peerId] = new PeerState { Peer = peer, ReceiveArmed = false };

            Interlocked.Increment(ref _peerCount);
            Log("Peer connected [" + peerId + "] (total: " + _peerCount + ")");

            // ── Wire transport callbacks (peerId-based lookup, no stale captures) ─

            // OnPacketReceived → look up peer, enqueue (peerId, segment) for deserialization
            peer.Connection.Transport.OnPacketReceived += (t, args, segment) =>
            {
                if (!_peers.TryGetValue(peerId, out _))
                {
                    segment.Release();
                    return;
                }
                Interlocked.Increment(ref _packetsReceived);
                _deserializeChannel.Writer.TryWrite((peerId, segment));
            };

            // OnPacketSent → clear ReceiveArmed flag so the polling receive thread can re-arm
            peer.Connection.Transport.OnPacketSent += (t) =>
            {
                if (_peers.TryGetValue(peerId, out var state))
                    state.ReceiveArmed = false;
            };

            // OnPacketSendFailed → release segment (no retry in demo)
            peer.Connection.Transport.OnPacketSendFailed += (t, segment, error) =>
            {
                Interlocked.Increment(ref _errors);
                Log("Send failed [" + peerId + "]: " + error);
                segment.Release();
            };

            // OnSerializeFailed / OnDeserializeFailed → log
            peer.OnSerializeFailed += (err) =>
            {
                Interlocked.Increment(ref _errors);
                Log("Serialize failed [" + peerId + "]: " + err);
            };

            peer.OnDeserializeFailed += (err) =>
            {
                Interlocked.Increment(ref _errors);
                Log("Deserialize failed [" + peerId + "]: " + err);
            };

            // Connection disconnect → remove peer state from dictionary
            peer.Connection.OnDisconnected += () =>
            {
                _peers.TryRemove(peerId, out _);
                Interlocked.Decrement(ref _peerCount);
                Log("Peer disconnected [" + peerId + "] (total: " + _peerCount + ")");
            };

            // ── Arm initial receive ───────────────────────────────────
            peer.Connection.Transport.ReceiveAsync();
        }

        // ═══════════════════════════════════════════════════════════════
        //  START / STOP
        // ═══════════════════════════════════════════════════════════════

        /// <summary>
        /// Runs the server: opens the listener, spawns all 5 pipeline threads,
        /// and begins accepting connections. Blocks until <see cref="Stop"/> or <see cref="Dispose"/> is called.
        /// </summary>
        /// <param name="address">The IP address to listen on.</param>
        /// <param name="port">The port to listen on.</param>
        public void Run(string address, int port)
        {
            _peerServer.StartListening(address, port);
            Log("Listening on " + address + ":" + port);

            // ── Spawn pipeline threads ────────────────────────────────

            var tReceive = Task.Run(RunReceive);
            var tDeserialize = Task.Run(RunDeserialize);
            var tProcess = Task.Run(RunProcess);
            var tSerialize = Task.Run(RunSerialize);
            var tSend = Task.Run(RunSend);

            // ── Start accepting connections ───────────────────────────
            _peerServer.AcceptConnection();

            // ── Wait for shutdown signal ──────────────────────────────
            _cts.Token.Register(() =>
            {
                Log("Shutting down...");
                _peerServer.StopListening();
                _deserializeChannel.Writer.Complete();
                _processChannel.Writer.Complete();
                _serializeChannel.Writer.Complete();
                _sendChannel.Writer.Complete();
            });

            _cts.Token.WaitHandle.WaitOne();

            // ── Wait for threads to drain ─────────────────────────────
            Task.WaitAll(
                new[] { tReceive, tDeserialize, tProcess, tSerialize, tSend },
                TimeSpan.FromSeconds(10));

            // ── Dispose all peers ─────────────────────────────────────
            foreach (var (_, state) in _peers)
                state.Peer.Dispose();
            _peers.Clear();

            _peerServer.Dispose();
            // Dispose() handles _cts cleanup — Start() only disposes peers & server

            Log("Server stopped. Stats — Received: " + PacketsReceived +
                ", Sent: " + PacketsSent +
                ", Processed: " + PacketsProcessed +
                ", Errors: " + Errors);
        }

        // ═══════════════════════════════════════════════════════════════
        //  THREAD: Receive
        // ═══════════════════════════════════════════════════════════════

        /// <summary>
        /// Polls connected peers and re-arms <c>ReceiveAsync</c> on any that are idle.
        /// </summary>
        async Task RunReceive()
        {
            try
            {
                while (!_cts.Token.IsCancellationRequested)
                {
                    foreach (var (_, state) in _peers)
                    {
                        if (!state.ReceiveArmed && state.Peer.IsConnected)
                        {
                            state.ReceiveArmed = true;
                            try
                            {
                                state.Peer.Connection.Transport.ReceiveAsync();
                            }
                            catch
                            {
                                state.ReceiveArmed = false;
                            }
                        }
                    }

                    await Task.Delay(50, _cts.Token);
                }
            }
            catch (OperationCanceledException) { }
        }

        // ═══════════════════════════════════════════════════════════════
        //  THREAD: Deserialize
        // ═══════════════════════════════════════════════════════════════

        /// <summary>
        /// Reads raw segments from <see cref="_deserializeChannel"/>, decrypts and
        /// deserializes them, then enqueues the resulting packets to <see cref="_processChannel"/>.
        /// </summary>
        async Task RunDeserialize()
        {
            await foreach (var (peerId, segment) in _deserializeChannel.Reader.ReadAllAsync(_cts.Token))
            {
                if (!_peers.TryGetValue(peerId, out var state))
                    continue;

                var result = state.Peer.DecryptAndDeserialize(segment);
                if (result.HasValue)
                {
                    var (packet, _) = result.Value; // handler is a no-op; process thread does type dispatch
                    _processChannel.Writer.TryWrite((peerId, packet));
                }
                // segment is already released by DecryptAndDeserialize on all paths
            }
        }

        // ═══════════════════════════════════════════════════════════════
        //  THREAD: Process
        // ═══════════════════════════════════════════════════════════════

        /// <summary>
        /// Reads packets from <see cref="_processChannel"/>, performs type dispatch,
        /// and produces response packets enqueued to <see cref="_serializeChannel"/>.
        /// </summary>
        async Task RunProcess()
        {
            await foreach (var (peerId, packet) in _processChannel.Reader.ReadAllAsync(_cts.Token))
            {
                try
                {
                    Interlocked.Increment(ref _packetsProcessed);

                    // Generate response based on packet type
                    if (packet is PingRequest ping)
                    {
                        Log("PING: \"" + ping.Text + "\" from " + peerId);
                        var pong = new PongResponse { Text = "Pong: " + ping.Text };
                        _serializeChannel.Writer.TryWrite((peerId, pong));
                    }
                    else if (packet is EchoPacket echo)
                    {
                        Log("ECHO: \"" + echo.Text + "\" from " + peerId);
                        var reply = new EchoPacket { Text = "Echo: " + echo.Text };
                        _serializeChannel.Writer.TryWrite((peerId, reply));
                    }
                    // Defensive: server should not receive PongResponse (it's a server→client response type).
                    // Log for debugging protocol violations.
                    else if (packet is PongResponse pong)
                    {
                        Log("UNEXPECTED PONG: \"" + pong.Text + "\" from " + peerId);
                    }
                }
                catch (Exception ex)
                {
                    Interlocked.Increment(ref _errors);
                    Log("Process error: " + ex.Message);
                }
            }
        }

        // ═══════════════════════════════════════════════════════════════
        //  THREAD: Serialize
        // ═══════════════════════════════════════════════════════════════

        /// <summary>
        /// Reads response packets from <see cref="_serializeChannel"/>, serializes and
        /// encrypts them, then enqueues to <see cref="_sendChannel"/>.
        /// </summary>
        async Task RunSerialize()
        {
            await foreach (var (peerId, packet) in _serializeChannel.Reader.ReadAllAsync(_cts.Token))
            {
                if (!_peers.TryGetValue(peerId, out var state))
                    continue;

                var peer = state.Peer;
                var segment = peer.SerializeAndEncrypt(packet);

                if (segment.SegmentIndex != 0)
                {
                    _sendChannel.Writer.TryWrite((peerId, segment, packet.PacketSize));
                }
            }
        }

        // ═══════════════════════════════════════════════════════════════
        //  THREAD: Send
        // ═══════════════════════════════════════════════════════════════

        /// <summary>
        /// Reads serialized segments from <see cref="_sendChannel"/>, transmits them
        /// via <see cref="IPeer.Send"/>, and increments the sent counter.
        /// </summary>
        async Task RunSend()
        {
            await foreach (var (peerId, segment, packetSize) in _sendChannel.Reader.ReadAllAsync(_cts.Token))
            {
                if (!_peers.TryGetValue(peerId, out var state))
                {
                    segment.Release();
                    continue;
                }

                state.Peer.Send(segment, packetSize);
                Interlocked.Increment(ref _packetsSent);
            }
        }

        // ═══════════════════════════════════════════════════════════════
        //  DISPOSAL
        // ═══════════════════════════════════════════════════════════════

        /// <summary>Signals the server to shut down gracefully. Idempotent.</summary>
        public void Stop()
        {
            if (Interlocked.Exchange(ref _stopped, 1) == 1)
                return;
            _cts.Cancel();
        }

        /// <summary>Releases all resources. Idempotent.</summary>
        public void Dispose()
        {
            if (Interlocked.Exchange(ref _disposed, 1) == 1)
                return;
            if (Volatile.Read(ref _stopped) != 1)
                _cts.Cancel();
            _cts.Dispose();
        }

        // ═══════════════════════════════════════════════════════════════
        //  LOGGING
        // ═══════════════════════════════════════════════════════════════

        /// <summary>Prints a timestamped log line to the console.</summary>
        static void Log(string message)
        {
            var ts = DateTime.UtcNow.ToString("HH:mm:ss.fff");
            Console.WriteLine($"[SERVER {ts}] {message}");
        }
    }
}