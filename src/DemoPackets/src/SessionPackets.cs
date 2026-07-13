using System;
using DuneApplication.RequestResponse;
using DuneApplication.RequestResponse.Interfaces;
using DunePresentation.Packet.Interfaces;
using DuneTransport.BufferManager;

namespace DemoPackets
{
    /// <summary>
    /// Command packet for session management operations (create, join, leave, kick).
    /// </summary>
    /// <remarks>
    /// Correlated via the request/response framework. The <see cref="Command"/> field
    /// indicates the operation; <see cref="SessionName"/> and <see cref="TargetPeerName"/>
    /// provide context for the operation.
    /// </remarks>
    public class SessionCommand : CorrelatedPacketBase, ICorrelatedPacket
    {
        public override ushort PacketId => 0x0006;
        public string Command { get; set; } = "";
        public string SessionName { get; set; } = "";
        public string TargetPeerName { get; set; } = "";

        public override void WriteFieldsToBuffer(System.Span<byte> buffer, out int bytesWritten)
        {
            // First write CorrelationId (16 bytes)
            if (!TryWriteCorrelationId(buffer, out int cidWritten))
            {
                bytesWritten = 0;
                return;
            }
            int offset = cidWritten;

            offset += PacketSerializationHelpers.WriteString(buffer.Slice(offset), Command);
            offset += PacketSerializationHelpers.WriteString(buffer.Slice(offset), SessionName);
            offset += PacketSerializationHelpers.WriteString(buffer.Slice(offset), TargetPeerName);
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

            if (!PacketSerializationHelpers.ReadString(buffer.Slice(offset), length - offset, out string cmd, out int c1)) return false;
            offset += c1;
            if (!PacketSerializationHelpers.ReadString(buffer.Slice(offset), length - offset, out string sname, out int c2)) return false;
            offset += c2;
            if (!PacketSerializationHelpers.ReadString(buffer.Slice(offset), length - offset, out string tname, out _)) return false;
            Command = cmd;
            SessionName = sname;
            TargetPeerName = tname;
            return true;
        }
    }

    /// <summary>
    /// Fire-and-forget broadcast message sent to multiple peers on a named channel.
    /// </summary>
    /// <remarks>
    /// Unlike the other packet types, this does not participate in request/response
    /// correlation. It is a simple publish-style message with a channel and text.
    /// </remarks>
    public class BroadcastMessage : IPacket
    {
        public Segment segment { get; set; }
        public int PacketSize { get; set; }
        public ushort PacketId => 0x0007;
        public string Channel { get; set; } = "";
        public string Text { get; set; } = "";

        public void WriteFieldsToBuffer(System.Span<byte> buffer, out int bytesWritten)
        {
            int offset = 0;
            offset += PacketSerializationHelpers.WriteString(buffer.Slice(offset), Channel);
            offset += PacketSerializationHelpers.WriteString(buffer.Slice(offset), Text);
            bytesWritten = offset;
        }

        public bool ReadFieldsFromBuffer(System.ReadOnlySpan<byte> buffer, int length)
        {
            int offset = 0;
            if (!PacketSerializationHelpers.ReadString(buffer.Slice(offset), length - offset, out string ch, out int c1)) return false;
            offset += c1;
            if (!PacketSerializationHelpers.ReadString(buffer.Slice(offset), length - offset, out string txt, out _)) return false;
            Channel = ch;
            Text = txt;
            return true;
        }
    }
}