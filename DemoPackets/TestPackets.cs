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
            var bytes = Encoding.UTF8.GetBytes(Text);
            bytes.CopyTo(buffer);
            bytesWritten = bytes.Length;
        }

        public override bool ReadFieldsFromBuffer(ReadOnlySpan<byte> buffer, int length)
        {
            Text = Encoding.UTF8.GetString(buffer.Slice(0, length));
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
            var bytes = Encoding.UTF8.GetBytes(Text);
            bytes.CopyTo(buffer);
            bytesWritten = bytes.Length;
        }

        public override bool ReadFieldsFromBuffer(ReadOnlySpan<byte> buffer, int length)
        {
            Text = Encoding.UTF8.GetString(buffer.Slice(0, length));
            return true;
        }
    }
}