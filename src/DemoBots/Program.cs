using System.Diagnostics;
using System.Net;
using DemoShared;
using DuneNetworkingUDP;
using DuneNetworkingInfrastructure;
using DuneNetworkingInfrastructure.Correlation;
using DuneNetworkingInfrastructure.Dispatch;
using DuneNetworkingInfrastructure.Packets;
using DuneNetworkingInfrastructure.Peers;

string host = GetStringArg(args, "--host", "127.0.0.1");
if (!TryGetIntArg(args, "--port", GameConstants.DefaultPort, out int port) || port is < 1 or > 65_535)
{
    Console.Error.WriteLine("Invalid --port: expected integer in [1, 65535].");
    return 1;
}

if (!TryGetIntArg(args, "--bots", 1_000, out int botCount) || botCount is < 1 or > 100_000)
{
    Console.Error.WriteLine("Invalid --bots: expected integer in [1, 100000].");
    return 1;
}

if (!TryGetIntArg(args, "--duration", 10, out int durationSeconds) || durationSeconds is < 1 or > 86_400)
{
    Console.Error.WriteLine("Invalid --duration: expected integer in [1, 86400].");
    return 1;
}

if (!TryGetIntArg(args, "--input-hz", 10, out int inputHz) || inputHz is < 1 or > 30)
{
    Console.Error.WriteLine("Invalid --input-hz: expected integer in [1, 30].");
    return 1;
}

var endpoint = new DnsEndPoint(host, port);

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

Console.WriteLine($"Spawning {botCount} real DuneClient UDP bots against {host}:{port} for {durationSeconds}s...");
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
        DuneClient<BotState>? client = null;
        bool registered = false;
        try
        {
            var botState = new BotState(id, counters);
            client = new DuneClient<BotState>(
                botState,
                registry,
                sharedDispatcher,
                new DuneClientOptions<BotState>
                {
                    RemoteEndPoint = endpoint,
                    ConnectTimeout = TimeSpan.FromSeconds(10),
                    Transport = new UdpNetworkHostOptions
                    {
                        MaxConnections = 1,
                        MaxDatagramBytes = UdpNetworkHostOptions.DefaultDatagramBytes,
                        ReaperInterval = TimeSpan.Zero,
                    },
                    CorrelationSweepInterval = TimeSpan.Zero,
                    Reconnect = new ReconnectPolicy { Enabled = false },
                });

            UdpConnectResult res = await client.ConnectAsync();
            if (!res.IsSuccess)
            {
                Interlocked.Increment(ref counters.ConnectFailures);
                return;
            }

            CorrelationResult<JoinResponse> join = default;
            const int MaxJoinAttempts = 4;
            for (int attempt = 0; attempt < MaxJoinAttempts && client.IsConnected; attempt++)
            {
                using var joinCts = new CancellationTokenSource(TimeSpan.FromSeconds(2));
                join = await client.SendRequestAsync<JoinRequest, JoinResponse>(
                    new JoinRequest { Name = $"Bot{id}" },
                    TimeSpan.FromSeconds(2),
                    cancellationToken: joinCts.Token);

                if (join.IsSuccess)
                {
                    break;
                }
            }

            if (!join.IsSuccess || !join.Response.Accepted)
            {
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
                registered = true;
            }
        }
        catch (Exception)
        {
            Interlocked.Increment(ref counters.ConnectFailures);
        }
        finally
        {
            if (client is not null && !registered)
            {
                await client.DisposeAsync();
            }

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
long sendDrops = 0;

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
        if (c.Send(in intent) == UdpSendStatus.Sent)
        {
            intentsSent++;
        }
        else
        {
            sendDrops++;
        }
    }

    long now = Stopwatch.GetTimestamp();
    if (now - lastLog >= Stopwatch.Frequency)
    {
        Console.WriteLine(
            $"[bots] alive={clients.Count(static c => c.IsConnected)} intents={intentsSent} sendDrops={sendDrops} selfUpdates={Interlocked.Read(ref counters.SelfUpdates)} shotsSeen={Interlocked.Read(ref counters.ShotsSeen)} damagesSeen={Interlocked.Read(ref counters.DamagesSeen)}");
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
    $"DONE: connected={counters.Connected}/{botCount}, failures={counters.ConnectFailures}, intents={intentsSent}, sendDrops={sendDrops}, selfUpdates={counters.SelfUpdates}, shotsSeen={counters.ShotsSeen}, damagesSeen={counters.DamagesSeen}");
return 0;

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
    private static readonly long ExpiryTicks = (long)(GameConstants.RemoteObjectExpirySeconds * Stopwatch.Frequency);

    public readonly SwarmCounters Counters = counters;
    private readonly Lock _targetLock = new();
    private readonly Dictionary<int, (float X, float Y, long LastSeenTicks)> _targets = [];
    private readonly List<int> _expiredScratch = [];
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
        long now = Stopwatch.GetTimestamp();
        using (_targetLock.EnterScope())
        {
            _targets[pkt.ObjectId] = (pkt.X, pkt.Y, now);
        }
    }

    public void OnBatchMove(in BatchMoveObjectsPacket pkt)
    {
        if (pkt.Entries is null)
        {
            return;
        }

        long now = Stopwatch.GetTimestamp();
        using (_targetLock.EnterScope())
        {
            for (int i = 0; i < pkt.Count; i++)
            {
                ObjectStateEntry e = pkt.Entries[i];
                _targets[e.ObjectId] = (e.X, e.Y, now);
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
        long now = Stopwatch.GetTimestamp();

        using (_targetLock.EnterScope())
        {
            _expiredScratch.Clear();
            foreach (KeyValuePair<int, (float X, float Y, long LastSeenTicks)> kvp in _targets)
            {
                if (now - kvp.Value.LastSeenTicks > ExpiryTicks)
                {
                    _expiredScratch.Add(kvp.Key);
                }
            }

            for (int i = 0; i < _expiredScratch.Count; i++)
            {
                _targets.Remove(_expiredScratch[i]);
            }

            foreach ((float tx, float ty, _) in _targets.Values)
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
