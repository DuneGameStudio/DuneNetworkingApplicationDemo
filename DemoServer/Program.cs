using System;
using System.Threading.Tasks;
using DemoServer;

class Program
{
    static void Main(string[] args)
    {
        Console.WriteLine("=== Dune Networking Demo Server ===");
        Console.WriteLine("Press Enter to shut down.\n");

        var server = new DemoServer.DemoServer();
        var serverTask = Task.Run(() => server.Run("127.0.0.1", 5000));

        // Wait for user input
        Console.ReadLine();
        server.Stop();

        try
        {
            serverTask.Wait(TimeSpan.FromSeconds(12));
        }
        catch
        {
            // Ignore timeout/cancellation
        }

        server.Dispose();
        Console.WriteLine("\nServer shut down.");
    }
}