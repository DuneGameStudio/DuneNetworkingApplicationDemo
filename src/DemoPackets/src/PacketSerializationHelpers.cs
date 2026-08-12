using System;
using System.Text;

namespace DemoPackets
{
    /// <summary>
    /// Shared serialization helpers for length-prefixed UTF-8 strings.
    /// </summary>
    /// <remarks>
    /// <para>
    /// Each string is encoded as a single-byte length prefix (max 255 bytes) followed by
    /// raw UTF-8 bytes. All packet types in this project use this helper to avoid
    /// duplicating serialization logic.
    /// </para>
    /// </remarks>
    public static class PacketSerializationHelpers
    {
        /// <summary>
        /// Writes a length-prefixed UTF-8 string to the destination buffer.
        /// </summary>
        /// <param name="dest">The buffer to write into.</param>
        /// <param name="value">The string to serialize.</param>
        /// <returns>The total number of bytes written (length byte + UTF-8 bytes).</returns>
        /// <exception cref="ArgumentOutOfRangeException">Thrown when the UTF-8 encoding exceeds 255 bytes.</exception>
        public static int WriteString(Span<byte> dest, string value)
        {
            int byteCount = Encoding.UTF8.GetByteCount(value);
            if (byteCount > 0xFF) throw new ArgumentOutOfRangeException(nameof(value), "String exceeds 255 bytes");
            if (byteCount + 1 > dest.Length) throw new ArgumentOutOfRangeException(nameof(dest), "Buffer too small for serialized string");
            dest[0] = (byte)byteCount;
            Encoding.UTF8.GetBytes(value, dest.Slice(1));
            return byteCount + 1;
        }

        /// <summary>
        /// Reads a length-prefixed UTF-8 string from the source buffer.
        /// </summary>
        /// <param name="src">The buffer to read from.</param>
        /// <param name="available">The number of valid bytes remaining in the buffer.</param>
        /// <param name="value">The deserialized string.</param>
        /// <param name="consumed">The total number of bytes consumed.</param>
        /// <returns>True if the string was read; otherwise false if the buffer is too small.</returns>
        public static bool ReadString(ReadOnlySpan<byte> src, int available, out string value, out int consumed)
        {
            if (available < 1) { value = ""; consumed = 0; return false; }
            int len = src[0];
            if (available < len + 1) { value = ""; consumed = 0; return false; }
            value = Encoding.UTF8.GetString(src.Slice(1, len));
            consumed = len + 1;
            return true;
        }
    }
}
