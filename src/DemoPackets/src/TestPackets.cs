using System;
using System.Text;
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
            // First write CorrelationId (16 bytes)
            if (!TryWriteCorrelationId(buffer, out int cidWritten))
            {
                bytesWritten = 0;
                return;
            }
            int offset = cidWritten;

            // Then write Text
            var bytes = Encoding.UTF8.GetBytes(Text);
            if (offset + bytes.Length > buffer.Length)
            {
                bytesWritten = 0;
                return;
            }
            bytes.CopyTo(buffer.Slice(offset));
            bytesWritten = offset + bytes.Length;
        }

        public override bool ReadFieldsFromBuffer(ReadOnlySpan<byte> buffer, int length)
        {
            // First read CorrelationId (16 bytes)
            if (!TryReadCorrelationId(buffer.Slice(0, Math.Min(16, length)), out Guid cid))
                return false;
            CorrelationId = cid;

            int offset = 16;
            if (length < offset)
                return false;

            // Then read Text
            Text = Encoding.UTF8.GetString(buffer.Slice(offset, length - offset));
            return true;
        }
    }

    /// <summary>
    /// Simple pong response packet used for testing request/response correlation.
    /// </summary>
    /// <remarks>
    /// Serializes a UTF-8 text field into the packet payload. Paired with <see cref="PingRequest"/>
    /// via the <see cref="RequestCorrelator"/> in the demo test suite.
    /// </remarks>
    public class PongResponse : CorrelatedPacketBase, ICorrelatedPacket
    {
        public override ushort PacketId => 0x0002;
        public string Text { get; set; } = "";

        public override void WriteFieldsToBuffer(Span<byte> buffer, out int bytesWritten)
        {
            // First write CorrelationId (16 bytes)
            if (!TryWriteCorrelationId(buffer, out int cidWritten))
            {
                bytesWritten = 0;
                return;
            }
            int offset = cidWritten;

            // Then write Text
            var bytes = Encoding.UTF8.GetBytes(Text);
            if (offset + bytes.Length > buffer.Length)
            {
                bytesWritten = 0;
                return;
            }
            bytes.CopyTo(buffer.Slice(offset));
            bytesWritten = offset + bytes.Length;
        }

        public override bool ReadFieldsFromBuffer(ReadOnlySpan<byte> buffer, int length)
        {
            // First read CorrelationId (16 bytes)
            if (!TryReadCorrelationId(buffer.Slice(0, Math.Min(16, length)), out Guid cid))
                return false;
            CorrelationId = cid;

            int offset = 16;
            if (length < offset)
                return false;

            // Then read Text
            Text = Encoding.UTF8.GetString(buffer.Slice(offset, length - offset));
            return true;
        }
    }
}