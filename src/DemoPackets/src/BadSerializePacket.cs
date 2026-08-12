using System;
using DuneApplication.RequestResponse;
using DuneApplication.RequestResponse.Interfaces;
using DunePresentation.Packet.Interfaces;
using DuneTransport.BufferManager;

namespace DemoPackets
{
    /// <summary>
    /// A packet that throws during WriteFieldsToBuffer to trigger CorrelationFailureReason.SerializationError.
    /// </summary>
    public class BadSerializePacket : CorrelatedPacketBase, ICorrelatedPacket
    {
        /// <inheritdoc />
        public override ushort PacketId => 0x0010;

        public string Text { get; set; } = "";

        /// <summary>Throws to trigger a serialization failure.</summary>
        public override void WriteFieldsToBuffer(Span<byte> buffer, out int bytesWritten)
        {
            throw new InvalidOperationException("Deliberate serialization failure for testing");
        }

        public override bool ReadFieldsFromBuffer(ReadOnlySpan<byte> buffer, int length)
        {
            return false;
        }
    }
}
