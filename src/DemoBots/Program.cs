using System.Diagnostics;
using System.Net;
using DemoShared;
using DuneNetworking;
using DuneNetworkingInfrastructure;
using DuneNetworkingInfrastructure.Correlation;
using DuneNetworkingInfrastructure.Dispatch;
using DuneNetworkingInfrastructure.Packets;
using DuneNetworkingInfrastructure.Peers;

string host = GetStringArg(args, "--host", "127.0.0.1");
int port = GetIntArg(args, "--port", GameConstants.DefaultPort);
int botCount = GetIntArg(args, "--bots", 1_000);
int durationSeconds = GetIntArg(args, "--duration", 10);
int inputHz = Math.Clamp(GetIntArg(args, "--input-hz", 10), 1, 30);

IPAddress ip;
if (!IPAddress.TryParse(host, out IPAddress? parsed))
{
    IPAddress[] resolved = await Dns.GetHostAddressesAsync(host);
    ip = Array.Find(resolved, static a => a.AddressFamily == System.Net.Sockets.AddressFamily.InterNetwork)
        ?? resolved[0];
}
else
{
    ip = parsed;
}

var endpoint = new IPEndPoint(ip, port);

// Single shared dispatcher across ALL bots (avoids spawning thousands of threads).
await using var sharedDispatcher = new ShardedWorkerDispatcher<BotState>(
    workerCount: Math.Clamp(Environment.ProcessorCount, 2, 8));

var registry = new PacketRegistry<BotState>()
    .RegisterResponse<JoinResponse>()
    .Register<SelfStatusPacket>(static (ref SelfStatusPacket pkt, DunePeer<BotState> peer) =>
        peer.App.OnSelfStatus(in pkt))
    .Register<SpawnObjectPacket>(static (ref SpawnObjectPacket pkt, DunePeer<BotState> peer) =>
        peer.App.OnSpawn(in pkt))
    .Register<BatchMoveObjectsPacket>(static (ref BatchMoveObjectsPacket pkt, DunePeer<BotState> peer) =>
        peer.App.OnBatchMove(in pkt))
    .Register<ShotFiredPacket>(static (ref ShotFiredPacket _, DunePeer<BotState> peer) =>
        Interlocked.Increment(ref peer.App.Counters.ShotsSeen))
    .Register<ObjectDamagedPacket>(static (ref ObjectDamagedPacket _, DunePeer<BotState> peer) =>
        Interlocked.Increment(ref peer.App.Counters.DamagesSeen))
    .Register<DespawnObjectPacket>(static (ref DespawnObjectPacket pkt, DunePeer<BotState> peer) =>
        peer.App.OnDespawn(in pkt));
registry.Freeze();

var counters = new SwarmCounters();
var clients = new List<DuneClient<BotState>>(botCount);
var states = new List<BotState>(botCount);

Console.WriteLine($"Spawning {botCount} real DuneClient TCP bots against {endpoint} for {durationSeconds}s...");
var connectSw = Stopwatch.StartNew();

using var connectGate = new SemaphoreSlim(64);
var connectLock = new Lock();
var connectTasks = new Task[botCount];

for (int i = 0; i < botCount; i++)
{
    int id = i + 1;
    connectTasks[i] = Task.Run(async () =>
    {
        await connectGate.WaitAsync();
        try
        {
            var botState = new BotState(id, counters);
            var client = new DuneClient<BotState>(
                botState,
                registry,
                sharedDispatcher,
                new DuneClientOptions<BotState>
                {
                    RemoteEndPoint = endpoint,
                    ConnectTimeout = TimeSpan.FromSeconds(10),
                    Transport = new NetworkHostOptions
                    {
                        MaxConnections = 1,
                        PreAllocatedConnections = 1,
                        ReceiveBufferBytes = 16_384,
                        SendBufferBytes = 8_192,
                        MaxPayloadLength = 4_096,
                        MaxInFlightReceiveSlabs = 2,
                        ReaperInterval = TimeSpan.Zero,
                    },
                    CorrelationSweepInterval = TimeSpan.Zero,
                    Reconnect = new ReconnectPolicy { Enabled = false },
                });

            ConnectResult res = await client.ConnectAsync();
            if (!res.IsSuccess)
            {
                await client.DisposeAsync();
                Interlocked.Increment(ref counters.ConnectFailures);
                return;
            }

            using var joinCts = new CancellationTokenSource(TimeSpan.FromSeconds(10));
            CorrelationResult<JoinResponse> join = await client.SendRequestAsync<JoinRequest, JoinResponse>(
                new JoinRequest { Name = $"Bot{id}" },
                TimeSpan.FromSeconds(10),
                joinCts.Token);

            if (!join.IsSuccess || !join.Response.Accepted)
            {
                await client.DisposeAsync();
                Interlocked.Increment(ref counters.ConnectFailures);
                return;
            }

            botState.X = join.Response.SpawnX;
            botState.Y = join.Response.SpawnY;
            Interlocked.Increment(ref counters.Connected);

            using (connectLock.EnterScope())
            {
                clients.Add(client);
                states.Add(botState);
            }
        }
        finally
        {
            connectGate.Release();
        }
    });
}

await Task.WhenAll(connectTasks);
connectSw.Stop();

Console.WriteLine($"Connected {counters.Connected}/{botCount} bots in {connectSw.Elapsed.TotalSeconds:F2}s (failures={counters.ConnectFailures}).");

long endTicks = Stopwatch.GetTimestamp() + (durationSeconds * Stopwatch.Frequency);
long lastLog = Stopwatch.GetTimestamp();
int stepDelayMs = Math.Max(1, 1_000 / inputHz);
long intentsSent = 0;

while (Stopwatch.GetTimestamp() < endTicks)
{
    for (int i = 0; i < clients.Count; i++)
    {
        DuneClient<BotState> c = clients[i];
        if (!c.IsConnected)
        {
            continue;
        }

        ActionIntentPacket intent = states[i].NextIntent();
        if (c.Send(in intent) == SendStatus.Queued)
        {
            intentsSent++;
        }
    }

    long now = Stopwatch.GetTimestamp();
    if (now - lastLog >= Stopwatch.Frequency)
    {
        Console.WriteLine(
            $"[bots] alive={clients.Count(static c => c.IsConnected)} intents={intentsSent} selfUpdates={Interlocked.Read(ref counters.SelfUpdates)} shotsSeen={Interlocked.Read(ref counters.ShotsSeen)} damagesSeen={Interlocked.Read(ref counters.DamagesSeen)}");
        lastLog = now;
    }

    await Task.Delay(stepDelayMs);
}

Console.WriteLine("Disconnecting bots...");
await Parallel.ForEachAsync(clients, new ParallelOptions { MaxDegreeOfParallelism = 64 }, async (c, _) =>
{
    await c.DisposeAsync();
});

Console.WriteLine(
    $"DONE: connected={counters.Connected}/{botCount}, failures={counters.ConnectFailures}, intents={intentsSent}, selfUpdates={counters.SelfUpdates}, shotsSeen={counters.ShotsSeen}, damagesSeen={counters.DamagesSeen}");

static string GetStringArg(string[] args, string name, string fallback)
{
    for (int i = 0; i < args.Length - 1; i++)
    {
        if (string.Equals(args[i], name, StringComparison.OrdinalIgnoreCase))
        {
            return args[i + 1];
        }
    }

    return fallback;
}

static int GetIntArg(string[] args, string name, int fallback)
{
    for (int i = 0; i < args.Length - 1; i++)
    {
        if (string.Equals(args[i], name, StringComparison.OrdinalIgnoreCase) &&
            int.TryParse(args[i + 1], out int value))
        {
            return value;
        }
    }

    return fallback;
}

sealed class SwarmCounters
{
    public int Connected;
    public int ConnectFailures;
    public long SelfUpdates;
    public long ShotsSeen;
    public long DamagesSeen;
}

sealed class BotState(int seed, SwarmCounters counters)
{
    public readonly SwarmCounters Counters = counters;
    private readonly Lock _targetLock = new();
    private readonly Dictionary<int, (float X, float Y)> _targets = [];
    private uint _rng = (uint)(seed * 2654435761u) | 1u;
    private uint _seq;
    private int _dirTicksLeft;
    private sbyte _mx;
    private sbyte _my;

    public float X;
    public float Y;

    public void OnSelfStatus(in SelfStatusPacket pkt)
    {
        Volatile.Write(ref X, pkt.X);
        Volatile.Write(ref Y, pkt.Y);
        Interlocked.Increment(ref Counters.SelfUpdates);
    }

    public void OnSpawn(in SpawnObjectPacket pkt)
    {
        using (_targetLock.EnterScope())
        {
            _targets[pkt.ObjectId] = (pkt.X, pkt.Y);
        }
    }

    public void OnBatchMove(in BatchMoveObjectsPacket pkt)
    {
        if (pkt.Entries is null)
        {
            return;
        }

        using (_targetLock.EnterScope())
        {
            for (int i = 0; i < pkt.Count; i++)
            {
                ObjectStateEntry e = pkt.Entries[i];
                _targets[e.ObjectId] = (e.X, e.Y);
            }
        }
    }

    public void OnDespawn(in DespawnObjectPacket pkt)
    {
        using (_targetLock.EnterScope())
        {
            _targets.Remove(pkt.ObjectId);
        }
    }

    public ActionIntentPacket NextIntent()
    {
        if (--_dirTicksLeft <= 0)
        {
            _dirTicksLeft = 10 + (int)(WorldMap.NextUInt(ref _rng) % 25);
            _mx = (sbyte)((int)(WorldMap.NextUInt(ref _rng) % 3) - 1);
            _my = (sbyte)((int)(WorldMap.NextUInt(ref _rng) % 3) - 1);
        }

        float aimAngle = (WorldMap.NextUInt(ref _rng) % 628) / 100f - MathF.PI;
        bool fire = (WorldMap.NextUInt(ref _rng) % 10) == 0;
        float myX = Volatile.Read(ref X);
        float myY = Volatile.Read(ref Y);

        using (_targetLock.EnterScope())
        {
            foreach ((float tx, float ty) in _targets.Values)
            {
                aimAngle = MathF.Atan2(ty - myY, tx - myX);
                fire = (WorldMap.NextUInt(ref _rng) % 3) == 0;
                break;
            }
        }

        return new ActionIntentPacket
        {
            Seq = ++_seq,
            MoveX = _mx,
            MoveY = _my,
            AimAngleQ = AngleCodec.Quantize(aimAngle),
            Flags = fire ? ActionFlags.Fire : ActionFlags.None,
        };
    }
}
