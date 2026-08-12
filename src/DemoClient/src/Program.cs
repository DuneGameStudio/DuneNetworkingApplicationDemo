using System;
using System.Threading.Tasks;
using DemoClient;
using DemoPackets;
using DuneApplication.RequestResponse.Interfaces;
using DunePresentation.Encryption.Interface;

class Program
{
    static async Task Main(string[] args)
    {
        Console.WriteLine("=== Dune Networking Demo Client ===");

        bool useEncryption = false;
        bool useTaggedStrategy = false;
        foreach (var arg in args)
        {
            if (arg == "--encrypt" || arg == "-e")
                useEncryption = true;
            if (arg == "--tagged" || arg == "-t")
                useTaggedStrategy = true;
        }

        if (useEncryption)
        {
            Console.WriteLine("Encryption: XOR (key 0xAB)");
        }
        else
        {
            Console.WriteLine("Encryption: none (PassThroughEncryptor)");
        }

        if (useTaggedStrategy)
        {
            Console.WriteLine("Correlation strategy: TaggedCorrelationStrategy");
        }
        else
        {
            Console.WriteLine("Correlation strategy: default (sequential)");
        }
        Console.WriteLine();

        Console.WriteLine("Press Enter to shut down.\n");

        IPacketEncryptor encryptor = useEncryption ? (IPacketEncryptor)new XorEncryptor(0xAB) : new PassThroughEncryptor();
        Func<ICorrelationStrategy>? strategyFactory = useTaggedStrategy ? () => new TaggedCorrelationStrategy() : null;
        var demo = new DuneClientDemo("127.0.0.1", 5000, () => encryptor, strategyFactory);

        // Wait for user input
        Console.ReadLine();
        demo.Stop();
        await demo.DisposeAsync();

        Console.WriteLine("\nClient shut down.");
    }
}