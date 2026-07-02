using System;
using DemoClient;

class Program
{
    static void Main(string[] args)
    {
        Console.WriteLine("=== Dune Networking Demo Client ===");

        bool useEncryption = false;
        foreach (var arg in args)
        {
            if (arg == "--encrypt" || arg == "-e")
                useEncryption = true;
        }

        if (useEncryption)
        {
            Console.WriteLine("Encryption: XOR (key 0xAB)");
            Console.WriteLine("WARNING: Client-side encryption is not supported. DuneClient constructs its");
            Console.WriteLine("own PeerClient without an encryptor factory parameter. Encryption is only");
            Console.WriteLine("applied server-side (PeerServer).");
        }
        else
        {
            Console.WriteLine("Encryption: none");
        }
        Console.WriteLine();

        Console.WriteLine("Press Enter to shut down.\n");

        var demo = new DuneClientDemo("127.0.0.1", 5000);

        // Wait for user input
        Console.ReadLine();
        demo.Stop();
        demo.Dispose();

        Console.WriteLine("\nClient shut down.");
    }
}