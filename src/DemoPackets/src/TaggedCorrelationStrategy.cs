using System;
using System.Threading;
using DuneApplication.RequestResponse.Interfaces;
using DunePresentation.Packet.Interfaces;

namespace DemoPackets
{
    /// <summary>
    /// Correlation strategy that embeds the packet type ID in the high 16 bits
    /// and a per-type sequence counter in the low 16 bits.
    /// </summary>
    /// <remarks>
    /// <para>
    /// Generated IDs have the form: (PacketId &lt;&lt; 16) | (counter &amp; 0xFFFF).
    /// For example, PingRequest (0x0001) produces 0x00010001, 0x00010002, etc.
    /// LoginRequest (0x0004) produces 0x00040001, 0x00040002, etc.
    /// </para>
    /// <para>
    /// This makes correlation IDs visually identifiable by packet type in logs,
    /// aiding debugging and traceability in production scenarios.
    /// </para>
    /// </remarks>
    public class TaggedCorrelationStrategy : ICorrelationStrategy
    {
        /// <summary>Per-packet-type sequence counter. Shared across types (thread-safe).</summary>
        private int _counter;

        /// <summary>Generates a tagged correlation ID from the request packet.</summary>
        /// <param name="request">The request packet (inspected for PacketId).</param>
        /// <returns>A correlation ID with the packet type in the high 16 bits and a sequence counter in the low 16 bits.</returns>
        public int GenerateCorrelationId(ICorrelatedPacket request)
        {
            ushort packetType = ((IPacket)request).PacketId;
            int seq = Interlocked.Increment(ref _counter);
            if (seq <= 0)
            {
                Interlocked.Exchange(ref _counter, 0);
                seq = Interlocked.Increment(ref _counter);
            }
            return (packetType << 16) | (seq & 0xFFFF);
        }
    }
}
