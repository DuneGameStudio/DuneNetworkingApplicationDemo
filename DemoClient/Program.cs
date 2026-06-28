using System;
using DemoClient;

class Program
{
    static void Main(string[] args)
    {
        Console.WriteLine("=== Dune Networking Demo Client ===");
        Console.WriteLine("Press Enter to shut down.\n");

        var demo = new DuneClientDemo("127.0.0.1", 5000);

        // Wait for user input
        Console.ReadLine();
        demo.Stop();
        demo.Dispose();

        Console.WriteLine("\nClient shut down.");
    }
}