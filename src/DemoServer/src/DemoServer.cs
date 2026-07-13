using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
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
using DuneTransport.Transport;
using DuneTransport.Transport.Interface;
using DuneServer;
using DemoPackets;

namespace DemoServer
{
    /// <summary>
    /// Demo server that inherits from <see cref="DuneServer.DuneServer"/> and reuses
    /// its full 5-thread pipeline (Connection, Receive, S&C, Process, Send) and peer management.
    /// </summary>
    /// <remarks>
    /// <para>
    /// Reuses the base DuneServer for: connection accepting, receive arming,
    /// serialization & cryptography (decrypt/deserialize), and peer tracking.
    /// </para>
    /// <para>
    /// Business logic (ping/pong, echo, login, session commands, broadcast) runs inline
    /// on the base pipeline's Processing thread via the <see cref="HandlePacket"/> extension point.
    /// Responses are enqueued back to the base pipeline via <see cref="EnqueueResponse"/>().
    /// </para>
    /// </remarks>
    public sealed class DemoServer : DuneServer.DuneServer
    {
        // ── Lifecycle ──────────────────────────────────────────────────

        /// <summary>Optional per-connection encryptor (shared across connections).</summary>
        readonly IPacketEncryptor? _encryptor;

        int _stopped;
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
        /// Creates a new demo server with infrastructure composition and optional encryption.
        /// </summary>
        /// <param name="encryptor">Optional encryptor (one instance shared across connections).</param>
        public DemoServer(IPacketEncryptor? encryptor = null)
            : base(BuildRegistry(), encryptor != null ? () => encryptor : null)
        {
            _encryptor = encryptor;

            // Wire peer lifecycle via DunePeerManager events
            PeerManager.PeerConnected += OnPeerConnected;
            PeerManager.PeerDisconnected += OnPeerDisconnected;
        }

        /// <summary>Builds the packet registry with all demo packet types.</summary>
        static PacketRegistry BuildRegistry()
        {
            var registry = new PacketRegistry();
            registry.RegisterHandler<PingRequest>(0x0001, null!, _ => (ping) => { });
            registry.RegisterHandler<PongResponse>(0x0002, null!, _ => (pong) => { });
            registry.RegisterHandler<EchoPacket>(0x0003, null!, _ => (echo) => { });
            registry.RegisterHandler<LoginRequest>(0x0004, null!, _ => (login) => { });
            registry.RegisterHandler<LoginResponse>(0x0005, null!, _ => (resp) => { });
            registry.RegisterHandler<SessionCommand>(0x0006, null!, _ => (cmd) => { });
            registry.RegisterHandler<BroadcastMessage>(0x0007, null!, _ => (bc) => { });
            return registry;
        }

        // ═══════════════════════════════════════════════════════════════
        //  EXTENSION POINT: HandlePacket (called from base pipeline)
        // ═══════════════════════════════════════════════════════════════

        /// <summary>
        /// Performs type dispatch and business logic on the base pipeline's Processing thread.
        /// Responses are enqueued back to the base pipeline via EnqueueResponse().
        /// </summary>
        protected override bool HandlePacket(Guid peerId, IPacket packet)
        {
            Interlocked.Increment(ref _packetsReceived);

            try
            {
                Interlocked.Increment(ref _packetsProcessed);

                if (packet is PingRequest ping)
                {
                    Log("PING: \"" + ping.Text + "\" from " + peerId);
                    EnqueueResponse(peerId, new PongResponse { Text = "Pong: " + ping.Text, CorrelationId = ping.CorrelationId });
                }
                else if (packet is EchoPacket echo)
                {
                    Log("ECHO: \"" + echo.Text + "\" from " + peerId);
                    EnqueueResponse(peerId, new EchoPacket { Text = "Echo: " + echo.Text });
                }
                else if (packet is LoginRequest login)
                {
                    Log("LOGIN: \"" + login.Username + "\" token=\"" + login.AuthToken + "\" from " + peerId);
                    var managedPeer = PeerManager.GetPeer(peerId);
                    if (managedPeer != null)
                    {
                        managedPeer.Metadata["Username"] = login.Username;
                    }
                    var accepted = login.AuthToken != "invalid";
                    EnqueueResponse(peerId, new LoginResponse
                    {
                        Accepted = accepted,
                        Message = accepted ? "Welcome, " + login.Username : "Auth failed",
                        CorrelationId = login.CorrelationId
                    });
                }
                else if (packet is SessionCommand cmd)
                {
                    Log("SESSION CMD: \"" + cmd.Command + "\" name=\"" + cmd.SessionName + "\" from " + peerId);
                    var response = ProcessSessionCommand(peerId, cmd);
                    if (response != null)
                        EnqueueResponse(peerId, response);
                }
                else if (packet is BroadcastMessage broadcast)
                {
                    Log("BROADCAST: channel=\"" + broadcast.Channel + "\" text=\"" + broadcast.Text + "\" from " + peerId);
                    var session = SessionManager.GetSessionForPeer(peerId);
                    if (session != null)
                    {
                        foreach (var member in session.Peers)
                        {
                            if (member.PeerId != peerId)
                            {
                                EnqueueResponse(member.PeerId, new BroadcastMessage
                                {
                                    Channel = broadcast.Channel,
                                    Text = "[" + GetPeerName(peerId) + "] " + broadcast.Text
                                });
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

            return true; // Consume — don't invoke registered no-op handler
        }

        // ═══════════════════════════════════════════════════════════════
        //  PEER LIFECYCLE (via DunePeerManager events)
        // ═══════════════════════════════════════════════════════════════

        private new void OnPeerConnected(IManagedPeer managedPeer)
        {
            // Wire send metrics (base pipeline handles sending)
            Guid peerId = managedPeer.PeerId;
            managedPeer.Peer.Connection.Transport.OnPacketSent += (t) =>
            {
                Interlocked.Increment(ref _packetsSent);
            };
            managedPeer.Peer.Connection.Transport.OnPacketSendFailed += (t, seg, error) =>
            {
                Interlocked.Increment(ref _errors);
                Log("Send failed [" + peerId + "]: " + error);
            };

            Interlocked.Increment(ref _peerCount);
            Log("Peer connected [" + managedPeer.PeerId + "] (total: " + _peerCount + ")");
        }

        private void OnPeerDisconnected(IManagedPeer peer, DisconnectReason reason)
        {
            Guid peerId = peer.PeerId;
            Interlocked.Decrement(ref _peerCount);
            Log("Peer disconnected [" + peerId + "] reason: " + reason + " (total: " + _peerCount + ")");

            // Remove from session (defensive: base already removed from peer manager)
            try
            {
                SessionManager.RemovePeerFromSession(peerId);
            }
            catch
            {
                /* Defensive: session may have already been destroyed or peer may not
                 * be in any session at this point. Ignore. */
            }
        }

        // ═══════════════════════════════════════════════════════════════
        //  START / STOP
        // ═══════════════════════════════════════════════════════════════

        /// <summary>
        /// Runs the server: opens the listener, starts the base pipeline (Connection, Receive, S&C, Process, Send threads),
        /// and blocks until stopped. Business logic runs inline on the base pipeline's Processing thread via HandlePacket().
        /// </summary>
        public void Run(string address, int port)
        {
            StartListening(address, port);
            Log("Listening on " + address + ":" + port);

            // Base pipeline starts: Connection, Receive, S&C, Process, Send threads
            StartPipeline();

            // Block until Stop() or Dispose() is called (base.Stop cancels shutdown CTS)
            try
            {
                ShutdownWaitHandle.WaitOne();
            }
            catch { }

            // Shutdown
            Log("Shutting down...");
            StopListening();

            // Dispose remaining peers (PeerManager already removed them from its collection)
            foreach (IManagedPeer peer in PeerManager.Peers)
                peer.Peer.Dispose();

            Log("Server stopped. Received: " + PacketsReceived +
                ", Sent: " + PacketsSent +
                ", Processed: " + PacketsProcessed +
                ", Errors: " + Errors);
        }

        /// <summary>Looks up a peer's username from metadata, falling back to their GUID.</summary>
        string GetPeerName(Guid peerId)
        {
            var managedPeer = PeerManager.GetPeer(peerId);
            if (managedPeer != null && managedPeer.Metadata.TryGetValue("Username", out var name))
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
                        // Check if session with this name already exists
                        if (SessionManager.GetSessionByName(cmd.SessionName) != null)
                        {
                            return new PongResponse { Text = "Session '" + cmd.SessionName + "' already exists", CorrelationId = cmd.CorrelationId };
                        }
                        var newSession = SessionManager.Create(cmd.SessionName);
                        ((DuneServer.DuneSession)newSession).Activate();
                        Log("Session created: " + cmd.SessionName);
                        return new PongResponse { Text = "Session '" + cmd.SessionName + "' created", CorrelationId = cmd.CorrelationId };
                    }

                case "join":
                    {
                        var session = SessionManager.GetSessionByName(cmd.SessionName);
                        if (session == null)
                            return new PongResponse { Text = "Session '" + cmd.SessionName + "' not found", CorrelationId = cmd.CorrelationId };
                        SessionManager.AddPeerToSession(peerId, session.SessionId);
                    }
                    Log("Peer " + peerId + " joined session: " + cmd.SessionName);
                    return new PongResponse { Text = "Joined '" + cmd.SessionName + "'", CorrelationId = cmd.CorrelationId };

                case "leave":
                    SessionManager.RemovePeerFromSession(peerId);
                    SessionManager.AddPeerToSession(peerId, DefaultSession.SessionId);
                    Log("Peer " + peerId + " left session, returned to default");
                    return new PongResponse { Text = "Left session, back to default", CorrelationId = cmd.CorrelationId };

                case "destroy":
                    {
                        var session = SessionManager.GetSessionByName(cmd.SessionName);
                        if (session == null)
                            return new PongResponse { Text = "Session not found", CorrelationId = cmd.CorrelationId };
                        SessionManager.Destroy(session.SessionId);
                    }
                    Log("Session destroyed: " + cmd.SessionName);
                    return new PongResponse { Text = "Session '" + cmd.SessionName + "' destroyed", CorrelationId = cmd.CorrelationId };

                case "list":
                    var sessions = SessionManager.Sessions;
                    var names = new System.Text.StringBuilder();
                    foreach (ISession s in sessions)
                    {
                        if (names.Length > 0) names.Append(", ");
                        names.Append(s.Name);
                    }
                    return new PongResponse { Text = "Sessions: " + names, CorrelationId = cmd.CorrelationId };

                default:
                    return new PongResponse { Text = "Unknown command: " + cmd.Command, CorrelationId = cmd.CorrelationId };
            }
        }

        // ═══════════════════════════════════════════════════════════════
        //  DISPOSAL
        // ═══════════════════════════════════════════════════════════════

        /// <summary>Signals the server to shut down gracefully. Idempotent.</summary>
        public new void Stop()
        {
            if (Interlocked.Exchange(ref _stopped, 1) == 1) return;
            base.Stop();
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
