using System.Diagnostics;
using System.Net;
using DemoServer;
using DemoShared;
using DuneNetworkingUDP;
using DuneNetworkingInfrastructure;
using DuneNetworkingInfrastructure.Dispatch;

if (!TryGetIntArg(args, "--port", GameConstants.DefaultPort, out int port) || port is < 1 or > 65_535)
{
    Console.Error.WriteLine("Invalid --port: expected integer in [1, 65535].");
    return 1;
}

if (!TryGetIntArg(args, "--max-connections", 4_096, out int maxConnections) || maxConnections is < 1 or > 100_000)
{
    Console.Error.WriteLine("Invalid --max-connections: expected integer in [1, 100000].");
    return 1;
}

if (!TryGetIntArg(args, "--tick-hz", GameConstants.DefaultTickRateHz, out int tickRateHz) || tickRateHz is < 5 or > 60)
{
    Console.Error.WriteLine("Invalid --tick-hz: expected integer in [5, 60].");
    return 1;
}

if (!TryGetIntArg(args, "--seed", GameConstants.DefaultMapSeed, out int seed))
{
    Console.Error.WriteLine("Invalid --seed: expected 32-bit integer.");
    return 1;
}

if (!TryGetIntArg(args, "--tiles", GameConstants.DefaultTilesPerSide, out int tiles) ||
    tiles is < 16 or > 1024 ||
    (tiles % 16) != 0)
{
    Console.Error.WriteLine("Invalid --tiles: expected multiple of 16 in [16, 1024].");
    return 1;
}

var map = new WorldMap(seed, tiles, GameConstants.DefaultTileSize);
var world = new GameWorld(map);
var registry = GameWorld.CreateRegistry();
int maxQueuedItems = Math.Max(4_096, maxConnections * 16);
int maxPumpPerTick = Math.Max(2_048, maxConnections * 4);
using var dispatcher = new ManualPumpDispatcher<GameWorld>(maxQueuedItems: maxQueuedItems);
long packetDrops = 0;

await using var server = new DuneServer<GameWorld>(
    world,
    registry,
    dispatcher,
    new DuneServerOptions<GameWorld>
    {
        BindEndPoint = new IPEndPoint(IPAddress.IPv6Any, port),
        Transport = new UdpNetworkHostOptions
        {
            MaxConnections = maxConnections,
            MaxDatagramBytes = UdpNetworkHostOptions.DefaultDatagramBytes,
            RequireHandshakeCookie = true,
            AllowAddressMigration = true,
            ReaperInterval = TimeSpan.FromMilliseconds(500),
            IdleTimeout = TimeSpan.FromSeconds(15),
            HeartbeatInterval = TimeSpan.FromSeconds(3),
        },
        Listener = new UdpListenerOptions
        {
            ReusePortSockets = Math.Clamp(Environment.ProcessorCount, 1, 4),
            DualMode = true,
        },
        DefaultDeliveryMode = UdpDeliveryMode.UnreliableSequenced,
        MaxConsecutiveSendDrops = 20,
        OnPeerDisconnected = (peer, _) => peer.App.OnPeerDisconnected(peer),
        OnPacketDropped = _ => Interlocked.Increment(ref packetDrops),
    });

server.Start();
Console.WriteLine($"Dune UDP DemoServer listening on {server.BoundEndPoint} | Map {map.WorldSize}x{map.WorldSize} ({map.TilesPerSide}x{map.TilesPerSide} tiles, seed {map.Seed}) | {tickRateHz} Hz | MaxConnections {maxConnections}");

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

Console.WriteLine("Shutting down UDP DemoServer...");
await server.StopAsync();
return 0;

static bool TryGetIntArg(string[] args, string name, int fallback, out int value)
{
    for (int i = 0; i < args.Length - 1; i++)
    {
        if (string.Equals(args[i], name, StringComparison.OrdinalIgnoreCase))
        {
            return int.TryParse(args[i + 1], out value);
        }
    }

    value = fallback;
    return true;
}
