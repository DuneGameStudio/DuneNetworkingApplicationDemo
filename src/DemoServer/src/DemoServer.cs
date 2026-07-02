using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Channels;
using System.Threading.Tasks;
using DuneApplication.Peer;
using DuneApplication.Peer.Interfaces;
using DuneApplication.Session.Interfaces;
using DunePresentation.Encryption.Interface;
using DunePresentation.Packet;
using DunePresentation.Packet.Interfaces;
using DunePresentation.Peer;
using DunePresentation.Peer.Interfaces;
using DuneTransport.BufferManager;
using DuneServer;
using DemoPackets;

namespace DemoServer
{
    /// <summary>
    /// Demo server using infrastructure components (PeerServer, DunePeerManager, DuneSessionManager)
    /// in a composition that mirrors DuneServer's internal wiring, with a configurable PacketRegistry
    /// and optional encryption.
    /// </summary>
    /// <remarks>
    /// <para>
    /// Demonstrates manual composition of the same infrastructure components used internally
    /// by <see cref="DuneServer.DuneServer"/>, but with full control over the PacketRegistry
    /// for packet handler registration.
    /// </para>
    /// <para>
    /// The 5-thread pipeline model is preserved:
    /// </para>
    /// <list type="number">
    ///   <item><c>Receive</c>     — arms <see cref="ITransport.ReceiveAsync"/> on each peer</item>
    ///   <item><c>Deserialize</c> — decrypts &amp; deserializes raw segments into packets</item>
    ///   <item><c>Process</c>     — invokes packet handlers (business logic)</item>
    ///   <item><c>Serialize</c>   — serializes &amp; encrypts response packets</item>
    ///   <item><c>Send</c>        — transmits serialized segments over the socket</item>
    /// </list>
    /// </remarks>
    public sealed class DemoServer : IDisposable
    {
        /// <summary>Per-peer receive state for the polling receive loop.</summary>
        sealed class PeerState
        {
            public IManagedPeer ManagedPeer = null!;
            public volatile bool ReceiveArmed;
        }

        // ── Infrastructure components ──────────────────────────────────

        /// <summary>Raw peer factory — listens for and accepts connections.</summary>
        readonly PeerServer _peerServer;

        /// <summary>Tracks connected managed peers with predicate-based lookup.</summary>
        readonly DunePeerManager _peerManager;

        /// <summary>Manages session CRUD and peer-to-session mappings.</summary>
        readonly DuneSessionManager _sessionManager;

        /// <summary>Default session that all new peers join on connect.</summary>
        readonly ISession _defaultSession;

        // ── Per-peer receive state ─────────────────────────────────────

        /// <summary>Connected peers keyed by their <see cref="IManagedPeer.PeerId"/>.</summary>
        readonly ConcurrentDictionary<Guid, PeerState> _peerStates;

        // ── Pipeline channels ──────────────────────────────────────────

        /// <summary>Receive → Deserialize: segment keyed by peerId for safe late lookup.</summary>
        readonly Channel<(Guid PeerId, Segment Segment)> _deserializeChannel;

        /// <summary>Deserialize → Process: deserialized packets with their peer ID.</summary>
        readonly Channel<(Guid PeerId, IPacket Packet)> _processChannel;

        /// <summary>Process → Serialize: response packets ready for serialization.</summary>
        readonly Channel<(Guid PeerId, IPacket Packet)> _serializeChannel;

        /// <summary>Serialize → Send: encrypted segments ready for transmission.</summary>
        readonly Channel<(Guid PeerId, Segment Segment, int PacketSize)> _sendChannel;

        // ── Lifecycle ──────────────────────────────────────────────────

        /// <summary>Cancellation token for graceful shutdown.</summary>
        readonly CancellationTokenSource _cts;

        /// <summary>Optional per-connection encryptor factory (passed at construction).</summary>
        readonly IPacketEncryptor? _encryptor;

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

        // ── Session metadata helpers ───────────────────────────────────

        /// <summary>Lock for <see cref="_namedSessions"/> mutations.</summary>
        readonly object _sessionLock = new object();

        /// <summary>Named sessions for <see cref="SessionCommand"/> lookups (name → sessionId).</summary>
        readonly ConcurrentDictionary<string, Guid> _namedSessions = new ConcurrentDictionary<string, Guid>();

        // ═══════════════════════════════════════════════════════════════
        //  CONSTRUCTION
        // ═══════════════════════════════════════════════════════════════

        /// <summary>
        /// Creates a new demo server with infrastructure composition and optional encryption.
        /// </summary>
        /// <param name="encryptor">Optional encryptor factory (one instance shared across connections).</param>
        public DemoServer(IPacketEncryptor? encryptor = null)
        {
            _encryptor = encryptor;
            _peerStates = new ConcurrentDictionary<Guid, PeerState>();
            _cts = new CancellationTokenSource();

            _deserializeChannel = Channel.CreateUnbounded<(Guid, Segment)>();
            _processChannel = Channel.CreateUnbounded<(Guid, IPacket)>();
            _serializeChannel = Channel.CreateUnbounded<(Guid, IPacket)>();
            _sendChannel = Channel.CreateUnbounded<(Guid, Segment, int)>();

            // Build registry with all packet types
            var registry = new PacketRegistry();
            registry.RegisterHandler<PingRequest>(0x0001, _ => { });
            registry.RegisterHandler<PongResponse>(0x0002, _ => { });
            registry.RegisterHandler<EchoPacket>(0x0003, _ => { });
            registry.RegisterHandler<LoginRequest>(0x0004, _ => { });
            registry.RegisterHandler<LoginResponse>(0x0005, _ => { });
            registry.RegisterHandler<SessionCommand>(0x0006, _ => { });
            registry.RegisterHandler<BroadcastMessage>(0x0007, _ => { });

            // Compose infrastructure (mirrors DuneServer's pattern)
            _peerServer = encryptor != null
                ? new PeerServer(registry, () => encryptor)
                : new PeerServer(registry);
            _peerManager = new DunePeerManager();
            _sessionManager = new DuneSessionManager(_peerManager);

            // Create and activate default session
            _defaultSession = _sessionManager.Create("default");
            ((DuneServer.DuneSession)_defaultSession).Activate();

            // Wire PeerServer events
            _peerServer.OnPeerConnected += OnRawPeerConnected;
            _peerServer.OnAcceptFailed += error => Log("Accept failed: " + error);
        }

        // ═══════════════════════════════════════════════════════════════
        //  CONNECTION HANDLING
        // ═══════════════════════════════════════════════════════════════

        /// <summary>
        /// Handles a raw peer from <see cref="PeerServer"/>: wraps it in <see cref="DuneManagedPeer"/>,
        /// adds it to the peer manager and default session, and wires transport events.
        /// </summary>
        /// <remarks>
        /// PeerServer.OnPeerConnected fires with the raw IPeer. We create DuneManagedPeer,
        /// add to DunePeerManager (which fires IPeerManager.PeerConnected — a different event),
        /// and add to the default session. No double-firing: we do NOT subscribe to
        /// IPeerManager.PeerConnected in this demo.
        /// </remarks>
        void OnRawPeerConnected(IPeer peer)
        {
            var managedPeer = new DuneManagedPeer(peer);
            _peerManager.AddPeer(managedPeer);
            _sessionManager.AddPeerToSession(managedPeer.PeerId, _defaultSession.SessionId);

            _peerStates[managedPeer.PeerId] = new PeerState
            {
                ManagedPeer = managedPeer,
                ReceiveArmed = false
            };

            Interlocked.Increment(ref _peerCount);
            Log("Peer connected [" + managedPeer.PeerId + "] (total: " + _peerCount + ")");

            WirePeerEvents(managedPeer);
            managedPeer.Peer.Connection.Transport.ReceiveAsync();
        }

        /// <summary>Handles a peer disconnection: cleans up state and infrastructure tracking.</summary>
        void OnManagedPeerDisconnected(IManagedPeer peer, DisconnectReason reason)
        {
            Guid peerId = peer.PeerId;
            _peerStates.TryRemove(peerId, out _);
            Interlocked.Decrement(ref _peerCount);
            Log("Peer disconnected [" + peerId + "] reason: " + reason + " (total: " + _peerCount + ")");

            // Remove from infrastructure (DunePeerManager.RemovePeer fires IPeerManager.PeerDisconnected)
            _peerManager.RemovePeer(peer);
            try
            {
                _sessionManager.RemovePeerFromSession(peerId);
            }
            catch
            {
                /* Defensive: session may have already been destroyed or peer may not
                 * be in any session at this point. Ignore — we still clean up the peer
                 * from _peerStates above. */
            }
        }

        /// <summary>
        /// Wires all transport and peer event callbacks for a managed peer.
        /// Each callback captures the peerId (value) and the managedPeer (reference)
        /// for efficient lookups at execution time.
        /// </summary>
        void WirePeerEvents(IManagedPeer managedPeer)
        {
            var peer = managedPeer.Peer;
            var transport = peer.Connection.Transport;
            Guid peerId = managedPeer.PeerId;

            transport.OnPacketReceived += (t, args, segment) =>
            {
                if (!_peerStates.TryGetValue(peerId, out _))
                {
                    segment.Release();
                    return;
                }
                Interlocked.Increment(ref _packetsReceived);
                _deserializeChannel.Writer.TryWrite((peerId, segment));
            };

            transport.OnPacketSent += _ =>
            {
                if (_peerStates.TryGetValue(peerId, out var state))
                    state.ReceiveArmed = false;
            };

            transport.OnPacketSendFailed += (t, segment, error) =>
            {
                Interlocked.Increment(ref _errors);
                Log("Send failed [" + peerId + "]: " + error);
                segment.Release();
            };

            transport.OnPacketReceiveFailed += (t, error) =>
            {
                Interlocked.Increment(ref _errors);
                Log("Receive failed [" + peerId + "]: " + error);
            };

            peer.OnSerializeFailed += err =>
            {
                Interlocked.Increment(ref _errors);
                Log("Serialize failed [" + peerId + "]: " + err);
            };

            peer.OnDeserializeFailed += err =>
            {
                Interlocked.Increment(ref _errors);
                Log("Deserialize failed [" + peerId + "]: " + err);
            };

            peer.Connection.OnDisconnected += () =>
            {
                OnManagedPeerDisconnected(managedPeer, DisconnectReason.None);
            };
        }

        // ═══════════════════════════════════════════════════════════════
        //  START / STOP
        // ═══════════════════════════════════════════════════════════════

        /// <summary>
        /// Runs the server: opens the listener, spawns all 5 pipeline threads,
        /// and begins accepting connections. Blocks until <see cref="Stop"/> or <see cref="Dispose"/> is called.
        /// </summary>
        public void Run(string address, int port)
        {
            _peerServer.StartListening(address, port);
            Log("Listening on " + address + ":" + port);

            var tReceive = Task.Run(RunReceive);
            var tDeserialize = Task.Run(RunDeserialize);
            var tProcess = Task.Run(RunProcess);
            var tSerialize = Task.Run(RunSerialize);
            var tSend = Task.Run(RunSend);

            _peerServer.AcceptConnection();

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

            Task.WaitAll(
                new[] { tReceive, tDeserialize, tProcess, tSerialize, tSend },
                TimeSpan.FromSeconds(10));

            // Dispose peers
            foreach (var (_, state) in _peerStates)
                state.ManagedPeer.Peer.Dispose();
            _peerStates.Clear();

            _sessionManager.Dispose();
            _peerManager.Dispose();
            _peerServer.Dispose();

            Log("Server stopped. Received: " + PacketsReceived +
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
                    foreach (var (_, state) in _peerStates)
                    {
                        if (!state.ReceiveArmed && state.ManagedPeer.Peer.IsConnected)
                        {
                            state.ReceiveArmed = true;
                            try { state.ManagedPeer.Peer.Connection.Transport.ReceiveAsync(); }
                            catch (Exception ex)
                            {
                                state.ReceiveArmed = false;
                                Log("ReceiveAsync failed: " + ex.Message);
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
                if (!_peerStates.TryGetValue(peerId, out var state)) continue;
                var result = state.ManagedPeer.Peer.DecryptAndDeserialize(segment);
                if (result.HasValue)
                {
                    var (packet, _) = result.Value;
                    _processChannel.Writer.TryWrite((peerId, packet));
                }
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

                    if (packet is PingRequest ping)
                    {
                        Log("PING: \"" + ping.Text + "\" from " + peerId);
                        _serializeChannel.Writer.TryWrite((peerId, new PongResponse { Text = "Pong: " + ping.Text }));
                    }
                    else if (packet is EchoPacket echo)
                    {
                        Log("ECHO: \"" + echo.Text + "\" from " + peerId);
                        _serializeChannel.Writer.TryWrite((peerId, new EchoPacket { Text = "Echo: " + echo.Text }));
                    }
                    else if (packet is LoginRequest login)
                    {
                        Log("LOGIN: \"" + login.Username + "\" token=\"" + login.AuthToken + "\" from " + peerId);
                        if (_peerStates.TryGetValue(peerId, out var state))
                        {
                            state.ManagedPeer.Metadata["Username"] = login.Username;
                        }
                        var accepted = login.AuthToken != "invalid";
                        _serializeChannel.Writer.TryWrite((peerId, new LoginResponse
                        {
                            Accepted = accepted,
                            Message = accepted ? "Welcome, " + login.Username : "Auth failed"
                        }));
                    }
                    else if (packet is SessionCommand cmd)
                    {
                        Log("SESSION CMD: \"" + cmd.Command + "\" name=\"" + cmd.SessionName + "\" from " + peerId);
                        var response = ProcessSessionCommand(peerId, cmd);
                        if (response != null)
                            _serializeChannel.Writer.TryWrite((peerId, response));
                    }
                    else if (packet is BroadcastMessage broadcast)
                    {
                        Log("BROADCAST: channel=\"" + broadcast.Channel + "\" text=\"" + broadcast.Text + "\" from " + peerId);
                        var session = _sessionManager.GetSessionForPeer(peerId);
                        if (session != null)
                        {
                            foreach (var member in session.Peers)
                            {
                                if (member.PeerId != peerId)
                                {
                                    _serializeChannel.Writer.TryWrite((member.PeerId, new BroadcastMessage
                                    {
                                        Channel = broadcast.Channel,
                                        Text = "[" + GetPeerName(peerId) + "] " + broadcast.Text
                                    }));
                                }
                            }
                        }
                    }
                }
                catch (Exception ex)
                {
                    Interlocked.Increment(ref _errors);
                    Log("Process error: " + ex.Message);
                }
            }
        }

        /// <summary>Looks up a peer's username from metadata, falling back to their GUID.</summary>
        string GetPeerName(Guid peerId)
        {
            if (_peerStates.TryGetValue(peerId, out var state) &&
                state.ManagedPeer.Metadata.TryGetValue("Username", out var name))
                return name?.ToString() ?? peerId.ToString();
            return peerId.ToString();
        }

        /// <summary>Processes a <see cref="SessionCommand"/> and returns a response packet.</summary>
        PongResponse? ProcessSessionCommand(Guid peerId, SessionCommand cmd)
        {
            switch (cmd.Command)
            {
                case "create":
                    {
                        var newSession = _sessionManager.Create(cmd.SessionName);
                        ((DuneServer.DuneSession)newSession).Activate();
                        if (!_namedSessions.TryAdd(cmd.SessionName, newSession.SessionId))
                        {
                            _sessionManager.Destroy(newSession.SessionId);
                            return new PongResponse { Text = "Session '" + cmd.SessionName + "' already exists" };
                        }
                        Log("Session created: " + cmd.SessionName);
                        return new PongResponse { Text = "Session '" + cmd.SessionName + "' created" };
                    }

                case "join":
                    {
                        if (!_namedSessions.TryGetValue(cmd.SessionName, out var sessionId))
                            return new PongResponse { Text = "Session '" + cmd.SessionName + "' not found" };
                        _sessionManager.AddPeerToSession(peerId, sessionId);
                    }
                    Log("Peer " + peerId + " joined session: " + cmd.SessionName);
                    return new PongResponse { Text = "Joined '" + cmd.SessionName + "'" };

                case "leave":
                    _sessionManager.RemovePeerFromSession(peerId);
                    _sessionManager.AddPeerToSession(peerId, _defaultSession.SessionId);
                    Log("Peer " + peerId + " left session, returned to default");
                    return new PongResponse { Text = "Left session, back to default" };

                case "destroy":
                    {
                        Guid sid = Guid.Empty;
                        lock (_sessionLock)
                        {
                            if (!_namedSessions.TryGetValue(cmd.SessionName, out sid))
                                return new PongResponse { Text = "Session not found" };
                            _namedSessions.Remove(cmd.SessionName, out _);
                        }
                        _sessionManager.Destroy(sid);
                    }
                    Log("Session destroyed: " + cmd.SessionName);
                    return new PongResponse { Text = "Session '" + cmd.SessionName + "' destroyed" };

                case "list":
                    var sessions = _sessionManager.Sessions;
                    var names = new System.Text.StringBuilder();
                    foreach (ISession s in sessions)
                    {
                        if (names.Length > 0) names.Append(", ");
                        names.Append(s.Name);
                    }
                    return new PongResponse { Text = "Sessions: " + names };

                default:
                    return new PongResponse { Text = "Unknown command: " + cmd.Command };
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
                if (!_peerStates.TryGetValue(peerId, out var state)) continue;
                var segment = state.ManagedPeer.Peer.SerializeAndEncrypt(packet);
                if (segment.SegmentIndex != 0)
                    _sendChannel.Writer.TryWrite((peerId, segment, packet.PacketSize));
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
                if (!_peerStates.TryGetValue(peerId, out var state))
                {
                    segment.Release();
                    continue;
                }
                state.ManagedPeer.Peer.Send(segment, packetSize);
                Interlocked.Increment(ref _packetsSent);
            }
        }

        // ═══════════════════════════════════════════════════════════════
        //  DISPOSAL
        // ═══════════════════════════════════════════════════════════════

        /// <summary>Signals the server to shut down gracefully. Idempotent.</summary>
        public void Stop()
        {
            if (Interlocked.Exchange(ref _stopped, 1) == 1) return;
            _cts.Cancel();
        }

        /// <summary>Releases all resources. Idempotent.</summary>
        public void Dispose()
        {
            if (Interlocked.Exchange(ref _disposed, 1) == 1) return;
            if (Volatile.Read(ref _stopped) != 1) _cts.Cancel();
            _cts.Dispose();
        }

        // ═══════════════════════════════════════════════════════════════
        //  LOGGING
        // ═══════════════════════════════════════════════════════════════

        /// <summary>Prints a timestamped log line to the console.</summary>
        static void Log(string message)
        {
            var ts = DateTime.UtcNow.ToString("HH:mm:ss.fff");
            Console.WriteLine("[SERVER " + ts + "] " + message);
        }
    }
}
