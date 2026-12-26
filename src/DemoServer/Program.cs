using System.Diagnostics;
using System.Net;
using DemoServer;
using DemoShared;
using DuneNetworking;
using DuneNetworkingInfrastructure;
using DuneNetworkingInfrastructure.Dispatch;

if (!TryGetIntArg(args, "--port", GameConstants.DefaultPort, 1, 65_535, out int port) ||
    !TryGetIntArg(args, "--max-connections", 4_096, 1, 100_000, out int maxConnections) ||
    !TryGetIntArg(args, "--tick-hz", GameConstants.DefaultTickRateHz, 5, 60, out int tickRateHz) ||
    !TryGetIntArg(args, "--seed", GameConstants.DefaultMapSeed, int.MinValue, int.MaxValue, out int seed) ||
    !TryGetIntArg(args, "--tiles", GameConstants.DefaultTilesPerSide, 16, 1_024, out int tiles))
{
    return 1;
}

if (tiles % 16 != 0)
{
    Console.Error.WriteLine($"Invalid --tiles value '{tiles}': must be a multiple of 16 in [16, 1024].");
    return 1;
}

int maxQueuedItems = Math.Max(4_096, maxConnections * 16);
int maxPumpPerTick = Math.Max(2_048, maxConnections * 4);

var map = new WorldMap(seed, tiles, GameConstants.DefaultTileSize);
var world = new GameWorld(map);
var registry = GameWorld.CreateRegistry();
using var dispatcher = new ManualPumpDispatcher<GameWorld>(maxQueuedItems: maxQueuedItems);
long packetDrops = 0;

await using var server = new DuneServer<GameWorld>(
    world,
    registry,
    dispatcher,
    new DuneServerOptions<GameWorld>
    {
        BindEndPoint = new IPEndPoint(IPAddress.IPv6Any, port),
        Transport = new NetworkHostOptions
        {
            MaxConnections = maxConnections,
            PreAllocatedConnections = Math.Min(256, maxConnections),
            ReceiveBufferBytes = 16_384,
            SendBufferBytes = 32_768,
            MaxPayloadLength = 4_096,
            MaxInFlightReceiveSlabs = 4,
            ReaperInterval = TimeSpan.FromSeconds(1),
            PartialFrameTimeout = TimeSpan.FromSeconds(10),
            IdleTimeout = TimeSpan.FromSeconds(30),
        },
        Listener = new ListenerOptions { Backlog = 2_048, DualMode = true },
        MaxConsecutiveSendDrops = 20,
        OnPeerDisconnected = (peer, _) => peer.App.OnPeerDisconnected(peer),
        OnPacketDropped = _ => Interlocked.Increment(ref packetDrops),
    });

server.Start();
Console.WriteLine($"Dune DemoServer listening on {server.BoundEndPoint} | Map {map.WorldSize}x{map.WorldSize} ({map.TilesPerSide}x{map.TilesPerSide} tiles, seed {map.Seed}) | {tickRateHz} Hz | MaxConnections {maxConnections}");

using var cts = new CancellationTokenSource();
Console.CancelKeyPress += (_, e) =>
{
    e.Cancel = true;
    cts.Cancel();
};

double tickSeconds = 1.0 / tickRateHz;
long tickTicks = (long)(tickSeconds * Stopwatch.Frequency);
long nextTick = Stopwatch.GetTimestamp();
long lastLog = nextTick;
double maxTickMs = 0;
double sumTickMs = 0;
int ticksInWindow = 0;

while (!cts.IsCancellationRequested)
{
    long start = Stopwatch.GetTimestamp();
    dispatcher.Pump(maxPumpPerTick);
    world.Step(tickSeconds);
    double elapsedMs = Stopwatch.GetElapsedTime(start).TotalMilliseconds;

    sumTickMs += elapsedMs;
    if (elapsedMs > maxTickMs)
    {
        maxTickMs = elapsedMs;
    }

    ticksInWindow++;

    if (start - lastLog >= Stopwatch.Frequency)
    {
        double avgMs = ticksInWindow > 0 ? sumTickMs / ticksInWindow : 0;
        Console.WriteLine(
            $"[stats] online={world.PlayerCount} avgTick={avgMs:F2}ms maxTick={maxTickMs:F2}ms shotsOk={world.TotalValidShots} shotsRej={world.TotalRejectedShots} hits={world.TotalHits} kills={world.TotalKills} drops={Interlocked.Read(ref packetDrops)}");
        lastLog = start;
        sumTickMs = 0;
        maxTickMs = 0;
        ticksInWindow = 0;
    }

    nextTick += tickTicks;
    long remainingTicks = nextTick - Stopwatch.GetTimestamp();
    if (remainingTicks > 0)
    {
        int sleepMs = (int)((remainingTicks * 1000) / Stopwatch.Frequency);
        if (sleepMs > 1)
        {
            Thread.Sleep(sleepMs - 1);
        }

        while (Stopwatch.GetTimestamp() < nextTick && !cts.IsCancellationRequested)
        {
            Thread.SpinWait(16);
        }
    }
    else if (remainingTicks < -tickTicks * 4)
    {
        nextTick = Stopwatch.GetTimestamp();
    }
}

Console.WriteLine("Shutting down DemoServer...");
await server.StopAsync();
return 0;

static bool TryGetIntArg(string[] args, string name, int fallback, int min, int max, out int result)
{
    result = fallback;
    for (int i = 0; i < args.Length; i++)
    {
        if (!string.Equals(args[i], name, StringComparison.OrdinalIgnoreCase))
        {
            continue;
        }

        if (i + 1 >= args.Length)
        {
            Console.Error.WriteLine($"Missing value for {name}.");
            return false;
        }

        if (!int.TryParse(args[i + 1], out int value) || value < min || value > max)
        {
            Console.Error.WriteLine($"Invalid {name} value '{args[i + 1]}': must be an integer in [{min}, {max}].");
            return false;
        }

        result = value;
        return true;
    }

    return true;
}
