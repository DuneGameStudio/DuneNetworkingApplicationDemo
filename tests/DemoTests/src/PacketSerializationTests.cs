using System;
using DemoPackets;
using Xunit;

namespace DemoTests.Integration
{
    public class LoginRequestTests
    {
        [Fact]
        public void RoundTrip_PreservesUsernameAndAuthToken()
        {
            var original = new LoginRequest { Username = "player1", AuthToken = "abc123" };
            var buf = new byte[256];

            // Write correlation ID
            int correlationWritten;
            original.TryWriteCorrelationId(buf.AsSpan(), out correlationWritten);

            // Write fields
            original.WriteFieldsToBuffer(buf.AsSpan(correlationWritten), out int fieldWritten);

            // Read back
            var read = new LoginRequest();
            bool ok = read.TryReadCorrelationId(buf.AsSpan(), out var corrId);
            ok &= read.ReadFieldsFromBuffer(buf.AsSpan(correlationWritten), fieldWritten);

            Assert.True(ok);
            Assert.Equal(original.CorrelationId, corrId);
            Assert.Equal("player1", read.Username);
            Assert.Equal("abc123", read.AuthToken);
        }

        [Fact]
        public void PacketId_Is_0x0004()
        {
            Assert.Equal((ushort)0x0004, new LoginRequest().PacketId);
        }
    }

    public class LoginResponseTests
    {
        [Fact]
        public void RoundTrip_PreservesAcceptedAndMessage()
        {
            var original = new LoginResponse { Accepted = true, Message = "Welcome" };
            var buf = new byte[256];
            int correlationWritten;
            original.TryWriteCorrelationId(buf.AsSpan(), out correlationWritten);
            original.WriteFieldsToBuffer(buf.AsSpan(correlationWritten), out int fieldWritten);

            var read = new LoginResponse();
            bool ok = read.TryReadCorrelationId(buf.AsSpan(), out _);
            ok &= read.ReadFieldsFromBuffer(buf.AsSpan(correlationWritten), fieldWritten);

            Assert.True(ok);
            Assert.True(read.Accepted);
            Assert.Equal("Welcome", read.Message);
        }
    }

    public class SessionCommandTests
    {
        [Fact]
        public void RoundTrip_PreservesCommandAndFields()
        {
            var original = new SessionCommand { Command = "create", SessionName = "room-1", TargetPeerName = "" };
            var buf = new byte[256];
            int correlationWritten;
            original.TryWriteCorrelationId(buf.AsSpan(), out correlationWritten);
            original.WriteFieldsToBuffer(buf.AsSpan(correlationWritten), out int fieldWritten);

            var read = new SessionCommand();
            read.ReadFieldsFromBuffer(buf.AsSpan(correlationWritten), fieldWritten);

            Assert.Equal("create", read.Command);
            Assert.Equal("room-1", read.SessionName);
        }
    }

    public class BroadcastMessageTests
    {
        [Fact]
        public void RoundTrip_PreservesChannelAndText()
        {
            var original = new BroadcastMessage { Channel = "general", Text = "Hello all" };
            var buf = new byte[256];
            original.WriteFieldsToBuffer(buf.AsSpan(), out int fieldWritten);

            var read = new BroadcastMessage();
            read.ReadFieldsFromBuffer(buf.AsSpan(), fieldWritten);

            Assert.Equal("general", read.Channel);
            Assert.Equal("Hello all", read.Text);
        }

        [Fact]
        public void PacketId_Is_0x0007()
        {
            Assert.Equal((ushort)0x0007, new BroadcastMessage().PacketId);
        }
    }
}
