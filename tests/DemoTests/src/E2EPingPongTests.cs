using System;
using System.Net;
using System.Net.Sockets;
using System.Threading;
using System.Threading.Tasks;
using DuneApplication.Peer;
using DuneApplication.Peer.Interfaces;
using DuneApplication.RequestResponse;
using DuneApplication.RequestResponse.Interfaces;
using DunePresentation.Packet;
using DunePresentation.Packet.Interfaces;
using DemoPackets;
using DemoServer;
using DuneClient;
using ClientType = DuneClient.DuneClient;
using DuneServer;
using Xunit;

namespace DemoTests
{
    /// <summary>
    /// End-to-end integration tests that start a real DemoServer, connect a real DuneClient,
    /// and verify round-trip communication through the full pipeline.
    /// </summary>
    public class E2EPingPongTests : IDisposable
    {
        private DemoServer.DemoServer? _server;
        private ClientType? _client;
        private readonly int _port;

        public E2EPingPongTests()
        {
            // Find an available port by binding a probe socket
            using var probe = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp);
            probe.SetSocketOption(SocketOptionLevel.Socket, SocketOptionName.ReuseAddress, 1);
            probe.Bind(new IPEndPoint(IPAddress.Loopback, 0));
            _port = ((IPEndPoint)probe.LocalEndPoint!).Port;
        }

        public void Dispose()
        {
            try { _client?.Disconnect(); } catch { }
            try { _client?.Dispose(); } catch { }
            try { _server?.Stop(); } catch { }
            try { _server?.Dispose(); } catch { }
        }

        [Fact(Timeout = 30000)]
        public void E2E_PingPong_ResponseReceived()
        {
            // Arrange: Start DemoServer on an available port
            _server = new DemoServer.DemoServer();
            _server.StartListening("127.0.0.1", _port);
            _server.StartPipeline();

            // Small delay to let the accept loop start
            Thread.Sleep(200);

            // Create DuneClient with a registry for PongResponse
            var registry = new PacketRegistry();
            registry.RegisterHandler<PongResponse>(0x0002, null!, _ => (pong) => { });
            registry.RegisterHandler<EchoPacket>(0x0003, null!, _ => (echo) => { });
            registry.RegisterHandler<LoginResponse>(0x0005, null!, _ => (login) => { });

            _client = new ClientType(registry);

            // Wire pipeline for packet handling
            var pipeline = new DuneClient.DuneClientPipeline();
            var receivedResponse = new TaskCompletionSource<PongResponse>();
            pipeline.PacketHandler = packet =>
            {
                if (packet is ICorrelatedPacket correlated && _correlator != null)
                {
                    _correlator.OnResponse(correlated);
                }
            };
            _client.Pipeline = pipeline;

            // Disable reconnection for the test
            _client.ReconnectPolicy = new ReconnectPolicy(enabled: false);

            // Wire PeerConnected to set up correlator and send ping
            var connected = new TaskCompletionSource<IManagedPeer>();
            _client.PeerConnected += managedPeer =>
            {
                connected.TrySetResult(managedPeer);
            };

            // Act: Connect to server
            _client.Connect("127.0.0.1", _port);

            // Wait for connection
            var peer = connected.Task.Wait(TimeSpan.FromSeconds(5))
                ? connected.Task.Result
                : null;
            Assert.NotNull(peer);

            // Set up correlator and send PingRequest
            _correlator = new RequestCorrelator(peer.Peer);
            _correlator.RegisterCorrelation<PingRequest, PongResponse>();

            var ping = new PingRequest { Text = "hello" };
            _correlator.SendRequest<PingRequest, PongResponse>(
                ping,
                TimeSpan.FromSeconds(5),
                result =>
                {
                    if (result.Success)
                        receivedResponse.TrySetResult(result.Response!);
                    else
                        receivedResponse.TrySetException(
                            new Exception("Correlation failed: " + result.FailureReason));
                });

            // Assert: Receive PongResponse within timeout
            bool completed = receivedResponse.Task.Wait(TimeSpan.FromSeconds(10));
            Assert.True(completed, "Did not receive PongResponse within 10 seconds");

            var pong = receivedResponse.Task.Result;
            Assert.NotNull(pong);
            Assert.Equal("Pong: hello", pong.Text);
            Assert.Equal(ping.CorrelationId, pong.CorrelationId);

            // Cleanup
            _client.Disconnect();
            _server.Stop();
            Thread.Sleep(500); // Allow graceful shutdown
        }

        private RequestCorrelator? _correlator;
    }
}