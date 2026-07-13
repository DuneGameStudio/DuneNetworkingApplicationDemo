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
            // First write CorrelationId (16 bytes)
            if (!TryWriteCorrelationId(buffer, out int cidWritten))
            {
                bytesWritten = 0;
                return;
            }
            int offset = cidWritten;

            // Then write Username and AuthToken
            offset += PacketSerializationHelpers.WriteString(buffer.Slice(offset), Username);
            offset += PacketSerializationHelpers.WriteString(buffer.Slice(offset), AuthToken);
            bytesWritten = offset;
        }

        public override bool ReadFieldsFromBuffer(System.ReadOnlySpan<byte> buffer, int length)
        {
            // First read CorrelationId (16 bytes)
            if (!TryReadCorrelationId(buffer.Slice(0, Math.Min(16, length)), out Guid cid))
                return false;
            CorrelationId = cid;

            int offset = 16;
            if (length < offset)
                return false;

            // Then read Username and AuthToken
            if (!PacketSerializationHelpers.ReadString(buffer.Slice(offset), length - offset, out string username, out int uRead))
                return false;
            offset += uRead;
            Username = username;

            if (!PacketSerializationHelpers.ReadString(buffer.Slice(offset), length - offset, out string authToken, out _))
                return false;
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
            // First write CorrelationId (16 bytes)
            if (!TryWriteCorrelationId(buffer, out int cidWritten))
            {
                bytesWritten = 0;
                return;
            }
            int offset = cidWritten;

            // Then write Accepted byte and Message
            if (offset >= buffer.Length)
            {
                bytesWritten = 0;
                return;
            }
            buffer[offset] = (byte)(Accepted ? 1 : 0);
            offset++;

            int mOffset = PacketSerializationHelpers.WriteString(buffer.Slice(offset), Message);
            offset += mOffset;

            bytesWritten = offset;
        }

        public override bool ReadFieldsFromBuffer(System.ReadOnlySpan<byte> buffer, int length)
        {
            // First read CorrelationId (16 bytes)
            if (!TryReadCorrelationId(buffer.Slice(0, Math.Min(16, length)), out Guid cid))
                return false;
            CorrelationId = cid;

            int offset = 16;
            if (length < offset + 1)
                return false;

            // Then read Accepted byte and Message
            Accepted = buffer[offset] != 0;
            offset++;

            if (!PacketSerializationHelpers.ReadString(buffer.Slice(offset), length - offset, out string msg, out _))
                return false;
            Message = msg;
            return true;
        }
    }
}