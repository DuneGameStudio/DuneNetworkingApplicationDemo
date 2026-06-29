using System;
using System.Net.Sockets;
using DunePresentation.Encryption.Interface;
using DunePresentation.Packet;
using DunePresentation.Packet.Interfaces;
using DunePresentation.Peer;
using DunePresentation.Peer.Interfaces;
using DuneSession.SocketConnectors;
using DuneSession.SocketConnectors.Interface;
using DuneTransport.BufferManager;
using DuneTransport.Transport;
using DuneTransport.Transport.Interface;
using DemoPackets;
using Xunit;

namespace DemoTests
{
    public class PresentationTests
    {
        #region PacketRegistry Tests

        [Fact]
        public void RegisterHandler_StoresHandlerCorrectly()
        {
            var registry = new PacketRegistry();
            registry.RegisterHandler<EchoPacket>(0x0003, _ => { });

            // Verify storage indirectly: duplicate registration throws, confirming the entry exists.
            Assert.Throws<InvalidOperationException>(() =>
                registry.RegisterHandler<EchoPacket>(0x0003, _ => { }));
        }

        [Fact]
        public void RegisterHandler_ThrowsOnNullHandler()
        {
            var registry = new PacketRegistry();
            Assert.Throws<ArgumentNullException>(() =>
                registry.RegisterHandler<EchoPacket>(0x0003, null!));
        }

        [Fact]
        public void RegisterHandler_ThrowsOnDuplicatePacketId()
        {
            var registry = new PacketRegistry();
            registry.RegisterHandler<EchoPacket>(0x0003, _ => { });

            Assert.Throws<InvalidOperationException>(() =>
                registry.RegisterHandler<EchoPacket>(0x0003, _ => { }));
        }

        #endregion

        #region Peer Tests

        [Fact]
        public void Peer_Construction_ThrowsOnNullConnection()
        {
            var registry = new PacketRegistry();
            Assert.Throws<ArgumentNullException>(() =>
                new Peer(null!, registry));
        }

        [Fact]
        public void Peer_Construction_ThrowsOnNullRegistry()
        {
            var connection = new MockConnection();
            Assert.Throws<ArgumentNullException>(() =>
                new Peer(connection, null!));
        }

        [Fact]
        public void Peer_Construction_AcceptsNullEncryptor()
        {
            var connection = new MockConnection();
            var registry = new PacketRegistry();
            var peer = new Peer(connection, registry, encryptor: null);
            Assert.NotNull(peer);
            peer.Dispose();
        }

        [Fact]
        public void SerializeAndEncrypt_ReturnsSegment_WhenSuccessful()
        {
            var transport = new MockTransport { ReserveSendResult = true };
            var connection = new MockConnection(transport);
            var registry = new PacketRegistry();
            var peer = new Peer(connection, registry);

            var packet = new EchoPacket { Text = "hello" };
            var segment = peer.SerializeAndEncrypt(packet);

            Assert.True(segment.SegmentIndex > 0);
            peer.Dispose();
        }

        [Fact]
        public void SerializeAndEncrypt_ReturnsDefault_WhenPoolExhausted()
        {
            var transport = new MockTransport { ReserveSendResult = false };
            var connection = new MockConnection(transport);
            var registry = new PacketRegistry();
            var peer = new Peer(connection, registry);

            PacketError? error = null;
            peer.OnSerializeFailed += e => error = e;

            var packet = new EchoPacket { Text = "hello" };
            var segment = peer.SerializeAndEncrypt(packet);

            Assert.Equal(0, segment.SegmentIndex);
            Assert.Equal(PacketError.PoolExhausted, error);
            peer.Dispose();
        }

        [Fact]
        public void Send_DelegatesToTransport()
        {
            var transport = new MockTransport();
            var connection = new MockConnection(transport);
            var registry = new PacketRegistry();
            var peer = new Peer(connection, registry);

            var segment = new Segment { SegmentIndex = 1, Memory = new byte[64] };
            peer.Send(segment, 64);

            Assert.True(transport.SendCalled);
            Assert.Equal(1, transport.LastSentSegment!.Value.SegmentIndex);
            Assert.Equal(64, transport.LastSentSize);
            peer.Dispose();
        }

        [Fact]
        public void DisconnectAsync_DelegatesToConnection()
        {
            var connection = new MockConnection();
            var registry = new PacketRegistry();
            var peer = new Peer(connection, registry);

            peer.DisconnectAsync();

            Assert.True(connection.DisconnectCalled);
            peer.Dispose();
        }

        [Fact]
        public void Dispose_IsIdempotent()
        {
            var connection = new MockConnection();
            var registry = new PacketRegistry();
            var peer = new Peer(connection, registry);

            peer.Dispose();
            peer.Dispose(); // should not throw
        }

        #endregion

        #region PeerClient Tests

        [Fact]
        public void PeerClient_Construction_ThrowsOnNullRegistry()
        {
            Assert.Throws<ArgumentNullException>(() =>
                new PeerClient(null!));
        }

        [Fact]
        public void PeerClient_Construction_WithNullConnector_CreatesDefaultClientConnector()
        {
            var registry = new PacketRegistry();
            var client = new PeerClient(registry, client: null);

            Assert.NotNull(client);
            client.Dispose();
        }

        [Fact]
        public void PeerClient_ConnectAsync_DelegatesToConnector()
        {
            var connector = new MockClientConnector();
            var registry = new PacketRegistry();
            var client = new PeerClient(registry, client: connector);

            bool result = client.ConnectAsync("127.0.0.1", 8080);

            Assert.True(result);
            Assert.True(connector.ConnectCalled);
            Assert.Equal("127.0.0.1", connector.LastAddress);
            Assert.Equal(8080, connector.LastPort);
            client.Dispose();
        }

        [Fact]
        public void PeerClient_OnPeerConnected_FiresOnConnectionSuccess()
        {
            var connector = new MockClientConnector();
            var registry = new PacketRegistry();
            var client = new PeerClient(registry, client: connector);

            IPeer? connectedPeer = null;
            client.OnPeerConnected += p => connectedPeer = p;

            connector.SimulateConnected();

            Assert.NotNull(connectedPeer);
            Assert.IsType<Peer>(connectedPeer);
            client.Dispose();
        }

        [Fact]
        public void PeerClient_OnConnectFailed_FiresOnFailure()
        {
            var connector = new MockClientConnector();
            var registry = new PacketRegistry();
            var client = new PeerClient(registry, client: connector);

            SocketError? error = null;
            client.OnConnectFailed += e => error = e;

            connector.SimulateFailed();

            Assert.Equal(SocketError.ConnectionRefused, error);
            client.Dispose();
        }

        [Fact]
        public void PeerClient_Dispose_IsIdempotent()
        {
            var connector = new MockClientConnector();
            var registry = new PacketRegistry();
            var client = new PeerClient(registry, client: connector);

            client.Dispose();
            client.Dispose(); // should not throw
        }

        #endregion

        #region PeerServer Tests

        [Fact]
        public void PeerServer_Construction_ThrowsOnNullRegistry()
        {
            Assert.Throws<ArgumentNullException>(() =>
                new PeerServer(null!));
        }

        [Fact]
        public void PeerServer_Construction_WithNullConnector_CreatesDefaultServerConnector()
        {
            var registry = new PacketRegistry();
            var server = new PeerServer(registry, server: null);

            Assert.NotNull(server);
            server.Dispose();
        }

        [Fact]
        public void PeerServer_StartListening_DelegatesToConnector()
        {
            var connector = new MockServerConnector();
            var registry = new PacketRegistry();
            var server = new PeerServer(registry, server: connector);

            server.StartListening("127.0.0.1", 8080);

            Assert.True(connector.IsListening);
            Assert.Equal("127.0.0.1", connector.LastAddress);
            Assert.Equal(8080, connector.LastPort);
            server.Dispose();
        }

        [Fact]
        public void PeerServer_StopListening_DelegatesToConnector()
        {
            var connector = new MockServerConnector();
            var registry = new PacketRegistry();
            var server = new PeerServer(registry, server: connector);

            server.StartListening("127.0.0.1", 8080);
            server.StopListening();

            Assert.False(connector.IsListening);
            server.Dispose();
        }

        [Fact]
        public void PeerServer_AcceptConnection_DelegatesToConnector()
        {
            var connector = new MockServerConnector();
            var registry = new PacketRegistry();
            var server = new PeerServer(registry, server: connector);

            server.AcceptConnection();

            Assert.True(connector.AcceptCalled);
            server.Dispose();
        }

        [Fact]
        public void PeerServer_OnPeerConnected_FiresOnClientConnection()
        {
            var connector = new MockServerConnector();
            var registry = new PacketRegistry();
            var server = new PeerServer(registry, server: connector);

            IPeer? connectedPeer = null;
            server.OnPeerConnected += p => connectedPeer = p;

            connector.SimulateClientConnected();

            Assert.NotNull(connectedPeer);
            Assert.IsType<Peer>(connectedPeer);
            server.Dispose();
        }

        [Fact]
        public void PeerServer_OnAcceptFailed_FiresOnAcceptFailure()
        {
            var connector = new MockServerConnector();
            var registry = new PacketRegistry();
            var server = new PeerServer(registry, server: connector);

            SocketError? error = null;
            server.OnAcceptFailed += e => error = e;

            connector.SimulateAcceptFailed();

            Assert.Equal(SocketError.ConnectionRefused, error);
            server.Dispose();
        }

        [Fact]
        public void PeerServer_Dispose_IsIdempotent()
        {
            var connector = new MockServerConnector();
            var registry = new PacketRegistry();
            var server = new PeerServer(registry, server: connector);

            server.Dispose();
            server.Dispose(); // should not throw
        }

        #endregion
    }
}