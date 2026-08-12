using System;
using System.Threading.Tasks;
using DunePresentation.Encryption.Interface;
using DemoPackets;
using DemoServer;

class Program
{
    static async Task Main(string[] args)
    {
        Console.WriteLine("=== Dune Networking Demo Server ===");

        bool useEncryption = false;
        foreach (var arg in args)
        {
            if (arg == "--encrypt" || arg == "-e")
                useEncryption = true;
        }

        var encryptor = useEncryption ? (IPacketEncryptor)new XorEncryptor(0xAB) : new PassThroughEncryptor();
        if (useEncryption)
            Console.WriteLine("Encryption: XOR (key 0xAB)");
        else
            Console.WriteLine("Encryption: none (PassThroughEncryptor)");
        Console.WriteLine();

        Console.WriteLine("Press Enter to shut down.\n");

        var server = new DemoServer.DemoServer(encryptor);
        var serverTask = Task.Run(() => server.Run("127.0.0.1", 5000));

        // Wait for user input
        Console.ReadLine();
        server.Stop();

        try
        {
            await serverTask.WaitAsync(TimeSpan.FromSeconds(12));
        }
        catch
        {
            // Ignore timeout/cancellation
        }

        await server.DisposeAsync();
        Console.WriteLine("\nServer shut down.");
    }
}