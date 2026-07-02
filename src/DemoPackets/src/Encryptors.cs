using System;
using DunePresentation.Encryption.Interface;

namespace DemoPackets
{
    /// <summary>No-op encryptor that passes data through unchanged. Useful for testing the pipeline without encryption.</summary>
    public class PassThroughEncryptor : IPacketEncryptor
    {
        public void Encrypt(ReadOnlySpan<byte> source, Span<byte> destination) => source.CopyTo(destination);

        public void Decrypt(ReadOnlySpan<byte> source, Span<byte> destination) => source.CopyTo(destination);
    }

    /// <summary>Simple XOR cipher for demonstration. NOT SECURE -- for demo purposes only.</summary>
    public class XorEncryptor : IPacketEncryptor
    {
        private readonly byte _key;

        public XorEncryptor(byte key) => _key = key;

        public void Encrypt(ReadOnlySpan<byte> source, Span<byte> destination)
        {
            for (int i = 0; i < source.Length; i++)
                destination[i] = (byte)(source[i] ^ _key);
        }

        public void Decrypt(ReadOnlySpan<byte> source, Span<byte> destination)
        {
            // XOR is symmetric -- same operation for encrypt and decrypt
            for (int i = 0; i < source.Length; i++)
                destination[i] = (byte)(source[i] ^ _key);
        }
    }
}
