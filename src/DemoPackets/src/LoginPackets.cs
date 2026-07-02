using System;
using DuneApplication.RequestResponse;
using DuneApplication.RequestResponse.Interfaces;

namespace DemoPackets
{
    /// <summary>
    /// Login request packet sent by a client to authenticate with the server.
    /// </summary>
    /// <remarks>
    /// Correlated with <see cref="LoginResponse"/> via the request/response framework.
    /// </remarks>
    public class LoginRequest : CorrelatedPacketBase, ICorrelatedPacket
    {
        public override ushort PacketId => 0x0004;
        public string Username { get; set; } = "";
        public string AuthToken { get; set; } = "";

        public override void WriteFieldsToBuffer(System.Span<byte> buffer, out int bytesWritten)
        {
            int offset = 0;
            offset += PacketSerializationHelpers.WriteString(buffer.Slice(offset), Username);
            offset += PacketSerializationHelpers.WriteString(buffer.Slice(offset), AuthToken);
            bytesWritten = offset;
        }

        public override bool ReadFieldsFromBuffer(System.ReadOnlySpan<byte> buffer, int length)
        {
            int offset = 0;
            if (!PacketSerializationHelpers.ReadString(buffer.Slice(offset), length - offset, out string username, out int consumed)) return false;
            offset += consumed;
            if (!PacketSerializationHelpers.ReadString(buffer.Slice(offset), length - offset, out string authToken, out _)) return false;
            Username = username;
            AuthToken = authToken;
            return true;
        }
    }

    /// <summary>
    /// Login response packet sent by the server in reply to a <see cref="LoginRequest"/>.
    /// </summary>
    /// <remarks>
    /// Correlated with <see cref="LoginRequest"/> via the request/response framework.
    /// </remarks>
    public class LoginResponse : CorrelatedPacketBase, ICorrelatedPacket
    {
        public override ushort PacketId => 0x0005;
        public bool Accepted { get; set; }
        public string Message { get; set; } = "";

        public override void WriteFieldsToBuffer(System.Span<byte> buffer, out int bytesWritten)
        {
            buffer[0] = (byte)(Accepted ? 1 : 0);
            int offset = 1;
            offset += PacketSerializationHelpers.WriteString(buffer.Slice(offset), Message);
            bytesWritten = offset;
        }

        public override bool ReadFieldsFromBuffer(System.ReadOnlySpan<byte> buffer, int length)
        {
            if (length < 1) return false;
            Accepted = buffer[0] != 0;
            if (!PacketSerializationHelpers.ReadString(buffer.Slice(1), length - 1, out string msg, out _)) return false;
            Message = msg;
            return true;
        }
    }
}
