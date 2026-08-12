using System;
using DuneApplication.RequestResponse;
using DuneApplication.RequestResponse.Interfaces;

namespace DemoPackets
{
    /// <summary>
    /// Simple ping request packet used for testing request/response correlation.
    /// </summary>
    /// <remarks>
    /// Serializes a UTF-8 text field into the packet payload. Paired with <see cref="PongResponse"/>
    /// via the <see cref="RequestCorrelator"/> in the demo test suite.
    /// </remarks>
    public class PingRequest : CorrelatedPacketBase, ICorrelatedPacket
    {
        public override ushort PacketId => 0x0001;
        public string Text { get; set; } = "";

        public override void WriteFieldsToBuffer(Span<byte> buffer, out int bytesWritten)
        {
            // First write CorrelationId (4 bytes)
            if (!TryWriteCorrelationId(buffer, out int cidWritten))
            {
                bytesWritten = 0;
                return;
            }
            int offset = cidWritten;

            // Then write Text (length-prefixed, consistent with LoginRequest/SessionCommand)
            bytesWritten = offset + PacketSerializationHelpers.WriteString(buffer.Slice(offset), Text);
        }

        public override bool ReadFieldsFromBuffer(ReadOnlySpan<byte> buffer, int length)
        {
            // First read CorrelationId (4 bytes)
            if (!TryReadCorrelationId(buffer.Slice(0, Math.Min(4, length)), out int cid))
                return false;
            CorrelationId = cid;

            int offset = 4;
            if (length < offset)
                return false;

            // Then read Text (length-prefixed)
            if (!PacketSerializationHelpers.ReadString(buffer.Slice(offset), length - offset, out string text, out _))
                return false;
            Text = text;
            return true;
        }
    }

    /// <summary>
    /// Simple pong response packet used for testing request/response correlation.
    /// </summary>
    /// <remarks>
    /// Serializes a UTF-8 text field into the packet payload using length-prefixed encoding.
    /// Paired with <see cref="PingRequest"/> via the <see cref="RequestCorrelator"/> in the demo test suite.
    /// </remarks>
    public class PongResponse : CorrelatedPacketBase, ICorrelatedPacket
    {
        public override ushort PacketId => 0x0002;
        public string Text { get; set; } = "";

        public override void WriteFieldsToBuffer(Span<byte> buffer, out int bytesWritten)
        {
            // First write CorrelationId (4 bytes)
            if (!TryWriteCorrelationId(buffer, out int cidWritten))
            {
                bytesWritten = 0;
                return;
            }
            int offset = cidWritten;

            // Then write Text (length-prefixed, consistent with LoginRequest/SessionCommand)
            bytesWritten = offset + PacketSerializationHelpers.WriteString(buffer.Slice(offset), Text);
        }

        public override bool ReadFieldsFromBuffer(ReadOnlySpan<byte> buffer, int length)
        {
            // First read CorrelationId (4 bytes)
            if (!TryReadCorrelationId(buffer.Slice(0, Math.Min(4, length)), out int cid))
                return false;
            CorrelationId = cid;

            int offset = 4;
            if (length < offset)
                return false;

            // Then read Text (length-prefixed)
            if (!PacketSerializationHelpers.ReadString(buffer.Slice(offset), length - offset, out string text, out _))
                return false;
            Text = text;
            return true;
        }
    }
}