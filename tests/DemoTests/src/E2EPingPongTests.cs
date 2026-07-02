using System;
using System.Threading;
using System.Threading.Tasks;
using DuneApplication.Peer;
using DuneApplication.Peer.Interfaces;
using DuneClient;
using DunePresentation.Encryption.Interface;
using DunePresentation.Packet;
using DunePresentation.Peer;
using DunePresentation.Peer.Interfaces;
using DuneTransport.BufferManager.Interface;
using DuneTransport.Transport;
using DemoPackets;
using Xunit;

namespace DemoTests.Integration
{
    /// <summary>
    /// End-to-end integration tests using real TCP connections between a test server and client.
    /// Uses direct event handlers instead of RequestCorrelator because PingRequest/PongResponse
    /// do not serialize the CorrelationId field.
    /// </summary>
    public class E2EPingPongTests : IAsyncDisposable
    {
        private static int _portCounter = 15100;
        private static readonly object _portLock = new object();

        private static int GetNextPort()
        {
            lock (_portLock) return _portCounter++;
        }

        [Fact(Timeout = 30000)]
        public async Task E2E_PingPong_FullRoundTrip()
        {
            var port = GetNextPort();

            // ── Server side ──
            var serverRegistry = new PacketRegistry();
            serverRegistry.RegisterHandler<PingRequest>(0x0001, _ => { });
            serverRegistry.RegisterHandler<PongResponse>(0x0002, _ => { });

            using var peerServer = new PeerServer(serverRegistry);

            var serverReady = new TaskCompletionSource<IPeer>();
            peerServer.OnPeerConnected += (serverPeer) =>
            {
                serverReady.TrySetResult(serverPeer);

                serverPeer.Connection.Transport.OnPacketReceived += (t, args, segment) =>
                {
                    var result = serverPeer.DecryptAndDeserialize(segment);
                    if (result.HasValue && result.Value.Packet is PingRequest ping)
                    {
                        var pong = new PongResponse { Text = "Pong: " + ping.Text };

                        var sendSegment = serverPeer.SerializeAndEncrypt(pong);
                        if (sendSegment.SegmentIndex != 0)
                            serverPeer.Send(sendSegment, ((ISegmentManager)pong).PacketSize);
                    }

                    if (serverPeer.IsConnected)
                        serverPeer.Connection.Transport.ReceiveAsync();
                };

                serverPeer.Connection.Transport.OnPacketReceiveFailed += (t, err) => { };
                serverPeer.Connection.Transport.ReceiveAsync();
            };

            peerServer.StartListening("127.0.0.1", port);
            peerServer.AcceptConnection();

            // ── Client side ──
            var clientRegistry = new PacketRegistry();
            clientRegistry.RegisterHandler<PingRequest>(0x0001, _ => { });
            clientRegistry.RegisterHandler<PongResponse>(0x0002, _ => { });

            using var duneClient = new DuneClient.DuneClient(clientRegistry);

            var clientConnected = new TaskCompletionSource<IManagedPeer>();
            duneClient.PeerConnected += mp => clientConnected.TrySetResult(mp);

            duneClient.Connect("127.0.0.1", port);

            IManagedPeer? clientPeer = null;
            try
            {
                clientPeer = await clientConnected.Task.WaitAsync(TimeSpan.FromSeconds(5));
            }
            catch
            {
                Assert.Fail("Client failed to connect within 5s");
            }

            // Wait for server to accept
            try
            {
                await serverReady.Task.WaitAsync(TimeSpan.FromSeconds(5));
            }
            catch
            {
                Assert.Fail("Server did not accept connection within 5s");
            }

            // Wire client receive -> pong detection
            var pongReceived = new TaskCompletionSource<PongResponse>();
            var transport = clientPeer.Peer.Connection.Transport;
            transport.OnPacketReceived += (t, args, segment) =>
            {
                var result = clientPeer.Peer.DecryptAndDeserialize(segment);
                if (result.HasValue)
                {
                    if (result.Value.Packet is PongResponse pong)
                        pongReceived.TrySetResult(pong);
                }
                if (clientPeer.Peer.IsConnected)
                    transport.ReceiveAsync();
            };

            transport.OnPacketReceiveFailed += (t, err) => { };
            transport.ReceiveAsync();

            // Send ping
            var ping = new PingRequest { Text = "Hello" };
            var pingSegment = clientPeer.Peer.SerializeAndEncrypt(ping);
            if (pingSegment.SegmentIndex != 0)
                clientPeer.Peer.Send(pingSegment, ((ISegmentManager)ping).PacketSize);

            // Wait for pong
            var pong = await pongReceived.Task.WaitAsync(TimeSpan.FromSeconds(10));

            Assert.NotNull(pong);
            Assert.Contains("Hello", pong.Text);
            Assert.Contains("Pong", pong.Text);
        }

        [Fact(Timeout = 30000)]
        public async Task E2E_Encrypted_PingPong_WithXorEncryptor()
        {
            var port = GetNextPort();
            var encryptor = new XorEncryptor(0xAB);

            // ── Server side ──
            var serverRegistry = new PacketRegistry();
            serverRegistry.RegisterHandler<PingRequest>(0x0001, _ => { });
            serverRegistry.RegisterHandler<PongResponse>(0x0002, _ => { });

            using var peerServer = new PeerServer(serverRegistry, () => encryptor);

            var serverReady = new TaskCompletionSource<IPeer>();
            peerServer.OnPeerConnected += (serverPeer) =>
            {
                serverReady.TrySetResult(serverPeer);

                serverPeer.Connection.Transport.OnPacketReceived += (t, args, segment) =>
                {
                    var result = serverPeer.DecryptAndDeserialize(segment);
                    if (result.HasValue && result.Value.Packet is PingRequest ping)
                    {
                        var pong = new PongResponse { Text = "Encrypted Pong: " + ping.Text };

                        var sendSeg = serverPeer.SerializeAndEncrypt(pong);
                        if (sendSeg.SegmentIndex != 0)
                            serverPeer.Send(sendSeg, ((ISegmentManager)pong).PacketSize);
                    }

                    if (serverPeer.IsConnected)
                        serverPeer.Connection.Transport.ReceiveAsync();
                };

                serverPeer.Connection.Transport.OnPacketReceiveFailed += (t, _) => { };
                serverPeer.Connection.Transport.ReceiveAsync();
            };

            peerServer.StartListening("127.0.0.1", port);
            peerServer.AcceptConnection();

            // ── Client side ──
            var clientRegistry = new PacketRegistry();
            clientRegistry.RegisterHandler<PingRequest>(0x0001, _ => { });
            clientRegistry.RegisterHandler<PongResponse>(0x0002, _ => { });

            using var peerClient = new PeerClient(clientRegistry, () => encryptor);

            var clientConnected = new TaskCompletionSource<IPeer>();
            peerClient.OnPeerConnected += p => clientConnected.TrySetResult(p);

            peerClient.ConnectAsync("127.0.0.1", port);

            IPeer? clientPeer = null;
            try
            {
                clientPeer = await clientConnected.Task.WaitAsync(TimeSpan.FromSeconds(5));
            }
            catch
            {
                Assert.Fail("Encrypted client failed to connect");
            }

            // Wait for server to accept
            try
            {
                await serverReady.Task.WaitAsync(TimeSpan.FromSeconds(5));
            }
            catch
            {
                Assert.Fail("Server did not accept encrypted connection within 5s");
            }

            // Wire client receive -> pong detection
            var pongReceived = new TaskCompletionSource<PongResponse>();
            var transport = clientPeer.Connection.Transport;
            transport.OnPacketReceived += (t, args, segment) =>
            {
                var result = clientPeer.DecryptAndDeserialize(segment);
                if (result.HasValue && result.Value.Packet is PongResponse pong)
                    pongReceived.TrySetResult(pong);
                if (clientPeer.IsConnected)
                    transport.ReceiveAsync();
            };

            transport.OnPacketReceiveFailed += (t, err) => { };
            transport.ReceiveAsync();

            // Send ping
            var ping = new PingRequest { Text = "Encrypted" };
            var pingSegment = clientPeer.SerializeAndEncrypt(ping);
            if (pingSegment.SegmentIndex != 0)
                clientPeer.Send(pingSegment, ((ISegmentManager)ping).PacketSize);

            // Wait for pong
            var pong = await pongReceived.Task.WaitAsync(TimeSpan.FromSeconds(10));

            Assert.NotNull(pong);
            Assert.Contains("Encrypted", pong.Text);
            Assert.Contains("Pong", pong.Text);

        }

        public async ValueTask DisposeAsync() { }
    }
}
