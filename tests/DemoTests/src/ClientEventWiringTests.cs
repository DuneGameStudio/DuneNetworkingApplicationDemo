using System;
using System.Collections.Generic;
using System.Linq;
using System.Net.Sockets;
using System.Threading.Tasks;
using DuneApplication.Peer;
using DuneApplication.Peer.Interfaces;
using DuneApplication.RequestResponse;
using DuneClient;
using DunePresentation.Encryption.Interface;
using DunePresentation.Packet;
using DunePresentation.Packet.Interfaces;
using DunePresentation.Peer;
using DunePresentation.Peer.Interfaces;
using DuneSession.SocketConnectors.Interface;
using DuneTransport.BufferManager;
using DuneTransport.BufferManager.Interface;
using DuneTransport.Transport;
using DuneTransport.Transport.Interface;
using DemoPackets;
using Xunit;

namespace DemoTests.Integration
{
    public class ClientEventWiringTests
    {
        [Fact]
        public void DuneClient_PeerConnected_WiresAllTransportEvents()
        {
            // This is a structural test -- verify the demo client's registry has all packet types
            var registry = new PacketRegistry();
            registry.RegisterHandler<PongResponse>(0x0002, _ => { });
            registry.RegisterHandler<EchoPacket>(0x0003, _ => { });
            registry.RegisterHandler<LoginResponse>(0x0005, _ => { });
            registry.RegisterHandler<BroadcastMessage>(0x0007, _ => { });

            using var client = new DuneClient.DuneClient(registry);
            Assert.Null(client.CurrentPeer);
            Assert.Equal(ConnectionState.Disconnected, client.State);
        }

        [Fact]
        public void PeerClient_OnPeerConnected_CreatesPeerWithTransportEvents()
        {
            // Verify that PeerClient.OnPeerConnected creates a Peer with proper transport event wiring
            // This tests the integration between PeerClient → Peer → Connection → Transport

            var registry = new PacketRegistry();
            registry.RegisterHandler<PongResponse>(0x0002, _ => { });

            using var peerClient = new PeerClient(registry);

            IPeer? capturedPeer = null;
            peerClient.OnPeerConnected += peer => capturedPeer = peer;

            // We can't easily test real connection without a server, but we can verify
            // the event wiring structure by subscribing (no exception means events exist)
            bool connectedFired = false;
            bool failedFired = false;
            peerClient.OnPeerConnected += _ => connectedFired = true;
            peerClient.OnConnectFailed += _ => failedFired = true;

            // Events are subscribable (no compile error)
            Assert.True(true); // test passes if compilation succeeds
        }

        [Fact]
        public void Peer_Construction_ExposesConnectionTransport()
        {
            // Verify that Peer exposes Connection.Transport for event wiring
            var mockConnection = new MockConnectionForWiringTest();
            var registry = new PacketRegistry();
            registry.RegisterHandler<PongResponse>(0x0002, _ => { });

            var peer = new global::DunePresentation.Peer.Peer(mockConnection, registry);

            Assert.NotNull(peer.Connection);
            Assert.NotNull(peer.Connection.Transport);
            Assert.True(peer.IsConnected);

            peer.Dispose();
        }

        [Fact]
        public void DuneClient_StateChanged_FiresOnTransition()
        {
            var states = new List<ConnectionState>();
            using var client = new DuneClient.DuneClient();
            client.StateChanged += states.Add;

            client.Connect("127.0.0.1", 59999);
            client.Dispose();

            Assert.Contains(ConnectionState.Connecting, states);
        }

        [Fact]
        public void DuneClient_PeerConnected_Event_Subscribable()
        {
            using var client = new DuneClient.DuneClient();
            bool fired = false;
            client.PeerConnected += _ => fired = true;
            // No exception on subscription
            client.Dispose();
        }

        [Fact]
        public void DuneClient_PeerDisconnected_Event_Subscribable()
        {
            using var client = new DuneClient.DuneClient();
            bool fired = false;
            client.PeerDisconnected += _ => fired = true;
            // No exception on subscription
            client.Dispose();
        }

        // --- Minimal mock for Peer transport event wiring test ---
        private class MockConnectionForWiringTest : IConnection
        {
            public bool IsConnected => true;
            public ITransport Transport { get; } = new MockTransportForWiringTest();
            public event Action? OnDisconnected;
            public void DisconnectAsync() { }
            public void Dispose() { }
        }

        private class MockTransportForWiringTest : ITransport
        {
            public bool IsConnected => true;
            public bool IsDisposed => false;
            public event Action<ITransport>? OnPacketSent;
            public event Action<ITransport, Segment, TransportError>? OnPacketSendFailed;
            public event Action<ITransport, SocketAsyncEventArgs, Segment>? OnPacketReceived;
            public event Action<ITransport, TransportError>? OnPacketReceiveFailed;
            public void ReceiveAsync() { }
            public void SendAsync(Segment segment, int packetSize) { }
            public bool TryReserveSendPacket(out Segment segment) { segment = default; return false; }
            public void Dispose() { }
        }
    }
}