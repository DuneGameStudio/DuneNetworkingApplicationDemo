using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using DuneApplication.Peer;
using DuneApplication.Peer.Interfaces;
using DuneServer;
using DunePresentation.Packet;
using DunePresentation.Peer;
using DemoPackets;
using Xunit;

namespace DemoTests.Integration
{
    /// <summary>
    /// End-to-end integration tests for session management using real TCP connections.
    /// </summary>
    public class E2ESessionTests : IAsyncDisposable
    {
        private static int _portCounter = 15200;
        private static readonly object _portLock = new object();

        private static int GetNextPort()
        {
            lock (_portLock) return _portCounter++;
        }

        [Fact(Timeout = 30000)]
        public async Task E2E_DuneServer_PeerAssignedToDefaultSession()
        {
            var port = GetNextPort();

            var registry = new PacketRegistry();
            registry.RegisterHandler<PingRequest>(0x0001, _ => { });
            registry.RegisterHandler<PongResponse>(0x0002, _ => { });

            using var peerServer = new PeerServer(registry);
            using var peerManager = new DunePeerManager();
            using var sessionManager = new DuneSessionManager(peerManager);

            var defaultSession = sessionManager.Create("default");
            ((DuneServer.DuneSession)defaultSession).Activate();

            var serverReadyTcs = new TaskCompletionSource<bool>();
            peerServer.OnPeerConnected += (rawPeer) =>
            {
                var managed = new DuneManagedPeer(rawPeer);
                peerManager.AddPeer(managed);
                sessionManager.AddPeerToSession(managed.PeerId, defaultSession.SessionId);

                rawPeer.Connection.Transport.OnPacketReceiveFailed += (t, _) => { };
                rawPeer.Connection.Transport.ReceiveAsync();
                serverReadyTcs.TrySetResult(true);
            };

            peerServer.StartListening("127.0.0.1", port);
            peerServer.AcceptConnection();

            // Connect client
            var clientRegistry = new PacketRegistry();
            clientRegistry.RegisterHandler<PongResponse>(0x0002, _ => { });
            using var peerClient = new PeerClient(clientRegistry);

            var connectedTcs = new TaskCompletionSource<DunePresentation.Peer.Interfaces.IPeer>();
            peerClient.OnPeerConnected += p => connectedTcs.TrySetResult(p);
            peerClient.ConnectAsync("127.0.0.1", port);

            await connectedTcs.Task.WaitAsync(TimeSpan.FromSeconds(5));
            // Wait for server to process the connection (server-side OnPeerConnected)
            await serverReadyTcs.Task.WaitAsync(TimeSpan.FromSeconds(5));

            // Verify: server has 1 peer in default session
            Assert.Equal(1, peerManager.PeerCount);
            Assert.Equal(1, sessionManager.SessionCount);

            var serverPeer = peerManager.FindByPredicate(_ => true);
            Assert.NotNull(serverPeer);

            var peerSession = sessionManager.GetSessionForPeer(serverPeer.PeerId);
            Assert.NotNull(peerSession);
            Assert.Equal("default", peerSession.Name);

            peerClient.Dispose();
        }

        [Fact(Timeout = 30000)]
        public async Task E2E_DuneServer_MovePeerBetweenSessions()
        {
            var port = GetNextPort();

            var registry = new PacketRegistry();
            registry.RegisterHandler<PingRequest>(0x0001, _ => { });
            registry.RegisterHandler<PongResponse>(0x0002, _ => { });

            using var peerServer = new PeerServer(registry);
            using var peerManager = new DunePeerManager();
            using var sessionManager = new DuneSessionManager(peerManager);

            var defaultSession = sessionManager.Create("default");
            ((DuneServer.DuneSession)defaultSession).Activate();

            Guid? connectedPeerId = null;
            var serverReadyTcs = new TaskCompletionSource<bool>();
            peerServer.OnPeerConnected += (rawPeer) =>
            {
                var managed = new DuneManagedPeer(rawPeer);
                peerManager.AddPeer(managed);
                sessionManager.AddPeerToSession(managed.PeerId, defaultSession.SessionId);
                connectedPeerId = managed.PeerId;

                rawPeer.Connection.Transport.OnPacketReceiveFailed += (t, _) => { };
                rawPeer.Connection.Transport.ReceiveAsync();
                serverReadyTcs.TrySetResult(true);
            };

            peerServer.StartListening("127.0.0.1", port);
            peerServer.AcceptConnection();

            var clientRegistry = new PacketRegistry();
            clientRegistry.RegisterHandler<PongResponse>(0x0002, _ => { });
            using var peerClient = new PeerClient(clientRegistry);

            var connectedTcs = new TaskCompletionSource<DunePresentation.Peer.Interfaces.IPeer>();
            peerClient.OnPeerConnected += p => connectedTcs.TrySetResult(p);
            peerClient.ConnectAsync("127.0.0.1", port);

            await connectedTcs.Task.WaitAsync(TimeSpan.FromSeconds(5));
            await serverReadyTcs.Task.WaitAsync(TimeSpan.FromSeconds(5));

            // Create new session and move peer
            var newSession = sessionManager.Create("room-a");
            ((DuneServer.DuneSession)newSession).Activate();

            int moveEventFired = 0;
            sessionManager.PeerMoved += (_, _, _) => Interlocked.Increment(ref moveEventFired);

            sessionManager.MovePeer(connectedPeerId!.Value, newSession.SessionId);

            // Verify move
            Assert.Equal(1, moveEventFired);
            var peerSession = sessionManager.GetSessionForPeer(connectedPeerId.Value);
            Assert.NotNull(peerSession);
            Assert.Equal("room-a", peerSession.Name);

            // Verify default session no longer has the peer
            var defaultPeers = defaultSession.Peers;
            Assert.Empty(defaultPeers);

            peerClient.Dispose();
        }

        [Fact(Timeout = 30000)]
        public async Task E2E_DuneServer_DisconnectPeer_RemovesPeer()
        {
            var port = GetNextPort();

            var registry = new PacketRegistry();
            registry.RegisterHandler<PingRequest>(0x0001, _ => { });
            registry.RegisterHandler<PongResponse>(0x0002, _ => { });

            using var peerServer = new PeerServer(registry);
            using var peerManager = new DunePeerManager();
            using var sessionManager = new DuneSessionManager(peerManager);

            var defaultSession = sessionManager.Create("default");
            ((DuneServer.DuneSession)defaultSession).Activate();

            Guid? connectedPeerId = null;
            var serverReadyTcs = new TaskCompletionSource<bool>();
            peerServer.OnPeerConnected += (rawPeer) =>
            {
                var managed = new DuneManagedPeer(rawPeer);
                peerManager.AddPeer(managed);
                sessionManager.AddPeerToSession(managed.PeerId, defaultSession.SessionId);
                connectedPeerId = managed.PeerId;

                rawPeer.Connection.Transport.OnPacketReceiveFailed += (t, _) => { };
                rawPeer.Connection.Transport.ReceiveAsync();
                serverReadyTcs.TrySetResult(true);
            };

            int disconnectedCount = 0;
            peerManager.PeerDisconnected += (_, _) => Interlocked.Increment(ref disconnectedCount);

            peerServer.StartListening("127.0.0.1", port);
            peerServer.AcceptConnection();

            var clientRegistry = new PacketRegistry();
            clientRegistry.RegisterHandler<PongResponse>(0x0002, _ => { });
            using var peerClient = new PeerClient(clientRegistry);

            var connectedTcs = new TaskCompletionSource<DunePresentation.Peer.Interfaces.IPeer>();
            peerClient.OnPeerConnected += p => connectedTcs.TrySetResult(p);
            peerClient.ConnectAsync("127.0.0.1", port);

            await connectedTcs.Task.WaitAsync(TimeSpan.FromSeconds(5));
            await serverReadyTcs.Task.WaitAsync(TimeSpan.FromSeconds(5));

            Assert.Equal(1, peerManager.PeerCount);

            // Disconnect with Kick reason
            peerManager.DisconnectPeer(connectedPeerId!.Value, DisconnectReason.Kick);

            // Wait for peer to be removed (use event-driven sync instead of Task.Delay)
            await WaitForPeerRemoved(peerManager, TimeSpan.FromSeconds(5));

            // Verify peer was removed and PeerDisconnected event fired
            Assert.Equal(0, peerManager.PeerCount);
            Assert.True(disconnectedCount >= 1, "PeerDisconnected event should have fired");

            peerClient.Dispose();
        }

        private static async Task WaitForPeerRemoved(DunePeerManager peerManager, TimeSpan timeout)
        {
            var deadline = DateTimeOffset.UtcNow + timeout;
            while (DateTimeOffset.UtcNow < deadline)
            {
                if (peerManager.PeerCount == 0)
                    return;
                await Task.Delay(10);
            }
            // If we reach here, the peer wasn't removed in time, but we don't throw
            // The test assertions will fail if the peer wasn't removed
        }

        public async ValueTask DisposeAsync() { }
    }
}
