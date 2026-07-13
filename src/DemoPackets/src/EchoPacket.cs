using System;
using System.Text;
using DunePresentation.Packet.Interfaces;
using DuneTransport.BufferManager;
using DuneTransport.BufferManager.Interface;

namespace DemoPackets
{
    /// <summary>
    /// Simple echo packet that demonstrates fire-and-forget (non-correlated) messaging.
    /// </summary>
    /// <remarks>
    /// <para>
    /// Unlike <see cref="PingRequest"/>, this packet does not extend <c>CorrelatedPacketBase</c>
    /// and is not paired with a response. It demonstrates raw <see cref="IPacket"/> serialization
    /// through the presentation layer pipeline.
    /// </para>
    /// </remarks>
    public class EchoPacket : IPacket
    {
        /// <inheritdoc />
        public Segment segment { get; set; }

        /// <inheritdoc />
        public int PacketSize { get; set; }

        /// <summary>Gets the packet type identifier.</summary>
        public ushort PacketId => 0x0003;

        /// <summary>Gets or sets the echo message text.</summary>
        public string Text { get; set; } = "";

        /// <summary>Serializes the echo text into the provided buffer.</summary>
        /// <param name="buffer">The destination buffer.</param>
        /// <param name="bytesWritten">The number of bytes written.</param>
        public void WriteFieldsToBuffer(Span<byte> buffer, out int bytesWritten)
        {
            var bytes = Encoding.UTF8.GetBytes(Text);
            if (bytes.Length > buffer.Length)
            {
                bytesWritten = 0;
                return;
            }
            bytes.CopyTo(buffer);
            bytesWritten = bytes.Length;
        }

        /// <summary>Deserializes the echo text from the provided buffer.</summary>
        /// <param name="buffer">The source buffer.</param>
        /// <param name="length">The number of valid bytes.</param>
        /// <returns><c>true</c> if deserialization succeeded; otherwise <c>false</c>.</returns>
        public bool ReadFieldsFromBuffer(ReadOnlySpan<byte> buffer, int length)
        {
            Text = Encoding.UTF8.GetString(buffer.Slice(0, length));
            return true;
        }
    }
}