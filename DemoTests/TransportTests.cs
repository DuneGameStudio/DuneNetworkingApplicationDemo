using System;
using System.Buffers.Binary;
using System.Net;
using System.Net.Sockets;
using System.Threading;
using System.Threading.Tasks;
using DuneTransport.BufferManager;
using DuneTransport.Transport;
using DuneTransport.Transport.Interface;
using Xunit;

namespace DemoTests
{
    public class SocketPairFixture : IDisposable
    {
        public Socket ServerConn { get; }  // Accepted connection (for sending to client)
        public Socket Client { get; }
        private readonly Socket _listener;

        public SocketPairFixture()
        {
            _listener = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp);
            _listener.SetSocketOption(SocketOptionLevel.Socket, SocketOptionName.ReuseAddress, 1);
            _listener.Bind(new IPEndPoint(IPAddress.Loopback, 0));
            _listener.Listen(1);
            int port = ((IPEndPoint)_listener.LocalEndPoint!).Port;

            Client = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp);
            Client.Connect(new IPEndPoint(IPAddress.Loopback, port));
            ServerConn = _listener.Accept();
        }

        public void Dispose()
        {
            try { Client.Shutdown(SocketShutdown.Both); } catch { }
            try { Client.Close(); } catch { }
            try { ServerConn.Shutdown(SocketShutdown.Both); } catch { }
            try { ServerConn.Close(); } catch { }
            try { _listener.Close(); } catch { }
        }
    }

    public class TransportTests
    {
        [Fact]
        public void Transport_Construction_NullSocket_Throws()
        {
            Assert.Throws<ArgumentNullException>(() => new Transport(null!));
        }

        [Fact]
        public void Transport_Construction_DefaultState()
        {
            using var pair = new SocketPairFixture();
            var transport = new Transport(pair.Client);
            Assert.True(transport.IsConnected);
            Assert.False(transport.IsDisposed);
            transport.Dispose();
        }

        [Fact]
        public void Transport_ReceiveAsync_ObjectDisposed()
        {
            using var pair = new SocketPairFixture();
            var transport = new Transport(pair.Client);
            transport.Dispose();

            TransportError? error = null;
            transport.OnPacketReceiveFailed += (t, e) => error = e;
            transport.ReceiveAsync();
            Assert.Equal(TransportError.ObjectDisposed, error);
        }

        [Fact]
        public void Transport_ReceiveAsync_Disconnected_FiresSocketError()
        {
            using var pair = new SocketPairFixture();
            var transport = new Transport(pair.Client);
            pair.Client.Close();

            // Locally closed socket -> ReceiveAsync throws SocketException -> TransportError.SocketError
            // SocketDisconnected is only for remote FIN (BytesTransferred == 0)
            TransportError? error = null;
            transport.OnPacketReceiveFailed += (t, e) => error = e;
            transport.ReceiveAsync();
            Assert.Equal(TransportError.SocketError, error);
        }

        [Fact]
        public void Transport_ReceiveAsync_ReceiveAlreadyPending()
        {
            using var pair = new SocketPairFixture();
            var transport = new Transport(pair.Client);

            TransportError? error = null;
            transport.OnPacketReceiveFailed += (t, e) => error = e;

            transport.ReceiveAsync();
            transport.ReceiveAsync(); // second call should fail

            Assert.Equal(TransportError.ReceiveAlreadyPending, error);
            transport.Dispose();
        }

        [Fact]
        public async Task Transport_Receive_PartialHeader_Continues()
        {
            using var pair = new SocketPairFixture();
            var transport = new Transport(pair.Client);

            var tcs = new TaskCompletionSource<Segment>();
            transport.OnPacketReceived += (t, e, seg) => tcs.TrySetResult(seg);
            transport.OnPacketReceiveFailed += (t, e) => tcs.SetException(new Exception($"Receive failed: {e}"));
            transport.ReceiveAsync();

            byte[] header = new byte[2];
            BinaryPrimitives.WriteUInt16LittleEndian(header.AsSpan(), 3);

            pair.ServerConn.Send(header[0..1]);
            await Task.Delay(100);
            pair.ServerConn.Send(header[1..2]);
            await Task.Delay(100);
            pair.ServerConn.Send(new byte[] { 0xAA, 0xBB, 0xCC });

            var seg = await tcs.Task.WaitAsync(TimeSpan.FromSeconds(5));
            Assert.Equal(3, seg.Memory.Length);
            Assert.Equal(0xAA, seg.Memory.Span[0]);
            seg.Release();
            transport.Dispose();
        }

        [Fact]
        public async Task Transport_Receive_ZeroLengthPayload_ProtocolError()
        {
            using var pair = new SocketPairFixture();
            var transport = new Transport(pair.Client);

            var tcs = new TaskCompletionSource<TransportError>();
            transport.OnPacketReceiveFailed += (t, e) => tcs.TrySetResult(e);
            transport.ReceiveAsync();

            byte[] header = new byte[2]; // 0x0000 = length 0
            pair.ServerConn.Send(header);

            var error = await tcs.Task.WaitAsync(TimeSpan.FromSeconds(5));
            Assert.Equal(TransportError.ProtocolError, error);
            transport.Dispose();
        }

        [Fact]
        public async Task Transport_Receive_OversizedPayload_ProtocolError()
        {
            using var pair = new SocketPairFixture();
            var transport = new Transport(pair.Client);

            var tcs = new TaskCompletionSource<TransportError>();
            transport.OnPacketReceiveFailed += (t, e) => tcs.TrySetResult(e);
            transport.ReceiveAsync();

            // 257 bytes > 256 segment size
            byte[] header = new byte[2];
            BinaryPrimitives.WriteUInt16LittleEndian(header.AsSpan(), 257);
            byte[] payload = new byte[257];
            pair.ServerConn.Send(header);
            pair.ServerConn.Send(payload);

            var error = await tcs.Task.WaitAsync(TimeSpan.FromSeconds(5));
            Assert.Equal(TransportError.ProtocolError, error);
            transport.Dispose();
        }

        [Fact]
        public async Task Transport_Receive_ValidPacket_FiresOnPacketReceived()
        {
            using var pair = new SocketPairFixture();
            var transport = new Transport(pair.Client);

            var tcs = new TaskCompletionSource<Segment>();
            transport.OnPacketReceived += (t, e, seg) => tcs.TrySetResult(seg);
            transport.OnPacketReceiveFailed += (t, e) => tcs.SetException(new Exception(e.ToString()));
            transport.ReceiveAsync();

            // Send a 3-byte payload: header (0x03) + payload (AA, BB, CC)
            byte[] header = new byte[2];
            BinaryPrimitives.WriteUInt16LittleEndian(header.AsSpan(), 3);
            byte[] payload = new byte[] { 0xAA, 0xBB, 0xCC };

            pair.ServerConn.Send(header);
            pair.ServerConn.Send(payload);

            var seg = await tcs.Task.WaitAsync(TimeSpan.FromSeconds(5));
            Assert.True(seg.SegmentIndex > 0);
            Assert.Equal(3, seg.Memory.Length);
            Assert.Equal(0xAA, seg.Memory.Span[0]);
            Assert.Equal(0xBB, seg.Memory.Span[1]);
            Assert.Equal(0xCC, seg.Memory.Span[2]);
            seg.Release();
            transport.Dispose();
        }

        [Fact]
        public async Task Transport_SendAsync_InvalidSegment()
        {
            using var pair = new SocketPairFixture();
            var transport = new Transport(pair.Client);

            TransportError? error = null;
            transport.OnPacketSendFailed += (t, s, e) => error = e;
            transport.SendAsync(default(Segment), 100); // SegmentIndex == 0, invalid

            Assert.Equal(TransportError.InvalidSegment, error);
            transport.Dispose();
        }

        [Fact]
        public void Transport_TryReserveSendPacket_WhenDisposed()
        {
            using var pair = new SocketPairFixture();
            var transport = new Transport(pair.Client);
            transport.Dispose();
            Assert.False(transport.TryReserveSendPacket(out _));
        }

        [Fact]
        public void Transport_SendAsync_ObjectDisposed()
        {
            using var pair = new SocketPairFixture();
            var transport = new Transport(pair.Client);
            transport.Dispose();

            TransportError? error = null;
            transport.OnPacketSendFailed += (t, s, e) => error = e;
            transport.SendAsync(default, 0);
            Assert.Equal(TransportError.ObjectDisposed, error);
        }

        [Fact]
        public void Transport_SendAsync_Disconnected_FiresSocketError()
        {
            using var pair = new SocketPairFixture();
            var transport = new Transport(pair.Client);
            pair.Client.Close();

            // Locally closed socket -> SendAsync throws ObjectDisposedException -> TransportError.SocketError
            TransportError? error = null;
            transport.OnPacketSendFailed += (t, s, e) => { error = e; s.Release(); };
            if (transport.TryReserveSendPacket(out var seg))
            {
                seg.Memory.Span[0] = 0x01;
                transport.SendAsync(seg, 1);
            }
            Assert.Equal(TransportError.SocketError, error);
            transport.Dispose();
        }

        [Fact]
        public async Task Transport_SendAsync_ValidSegment_FiresOnPacketSent()
        {
            using var pair = new SocketPairFixture();
            var transport = new Transport(pair.Client);

            bool packetSent = false;
            var tcs = new TaskCompletionSource<bool>();
            transport.OnPacketSent += t => { packetSent = true; tcs.TrySetResult(true); };

            if (transport.TryReserveSendPacket(out var seg))
            {
                byte[] payload = new byte[] { 0x01, 0x02, 0x03 };
                payload.CopyTo(seg.Memory.Span);
                transport.SendAsync(seg, payload.Length);
            }

            await tcs.Task.WaitAsync(TimeSpan.FromSeconds(5));
            Assert.True(packetSent);
            transport.Dispose();
        }

        [Fact]
        public void Transport_Dispose_Idempotent()
        {
            using var pair = new SocketPairFixture();
            var transport = new Transport(pair.Client);
            transport.Dispose();
            transport.Dispose(); // Should not throw
            Assert.True(transport.IsDisposed);
        }

        [Fact]
        public void Transport_Dispose_WithInflightReceive_ReleasesSegment()
        {
            using var pair = new SocketPairFixture();
            var transport = new Transport(pair.Client);
            transport.ReceiveAsync();
            transport.Dispose();
            Assert.True(transport.IsDisposed);
        }

        [Fact]
        public void Transport_Dispose_WithInflightSend_ReleasesSegment()
        {
            using var pair = new SocketPairFixture();
            var transport = new Transport(pair.Client);

            if (transport.TryReserveSendPacket(out var seg))
            {
                seg.Memory.Span[0] = 0x01;
                transport.SendAsync(seg, 1);
            }
            transport.Dispose();
            Assert.True(transport.IsDisposed);
        }

        [Fact]
        public async Task Transport_SendReceive_RoundTrip()
        {
            // Two sockets connected, each with its own Transport
            var listener = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp);
            listener.SetSocketOption(SocketOptionLevel.Socket, SocketOptionName.ReuseAddress, 1);
            listener.Bind(new IPEndPoint(IPAddress.Loopback, 0));
            listener.Listen(1);
            int port = ((IPEndPoint)listener.LocalEndPoint!).Port;

            var client = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp);
            client.Connect(new IPEndPoint(IPAddress.Loopback, port));
            var server = listener.Accept();

            var tcsClientReceive = new TaskCompletionSource<Segment>();
            var tcsServerReceive = new TaskCompletionSource<Segment>();

            var clientTransport = new Transport(client);
            var serverTransport = new Transport(server);

            clientTransport.OnPacketReceived += (t, e, seg) => tcsClientReceive.TrySetResult(seg);
            serverTransport.OnPacketReceived += (t, e, seg) => tcsServerReceive.TrySetResult(seg);

            // Client sends to server
            byte[] clientPayload = { 0x11, 0x22, 0x33 };
            if (clientTransport.TryReserveSendPacket(out var cSeg))
            {
                clientPayload.CopyTo(cSeg.Memory.Span);
                clientTransport.SendAsync(cSeg, clientPayload.Length);
            }
            serverTransport.ReceiveAsync();

            var serverSeg = await tcsServerReceive.Task.WaitAsync(TimeSpan.FromSeconds(5));
            Assert.Equal(3, serverSeg.Memory.Length);
            Assert.Equal(0x11, serverSeg.Memory.Span[0]);
            serverSeg.Release();

            // Server sends back to client
            byte[] serverPayload = { 0x44, 0x55, 0x66 };
            if (serverTransport.TryReserveSendPacket(out var sSeg))
            {
                serverPayload.CopyTo(sSeg.Memory.Span);
                serverTransport.SendAsync(sSeg, serverPayload.Length);
            }
            clientTransport.ReceiveAsync();

            var clientSeg = await tcsClientReceive.Task.WaitAsync(TimeSpan.FromSeconds(5));
            Assert.Equal(3, clientSeg.Memory.Length);
            Assert.Equal(0x44, clientSeg.Memory.Span[0]);
            clientSeg.Release();

            clientTransport.Dispose();
            serverTransport.Dispose();
            client.Close();
            server.Close();
        }
    }
}
