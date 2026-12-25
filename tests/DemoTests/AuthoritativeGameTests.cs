using System.Collections.Concurrent;
using System.Net;
using DemoServer;
using DemoShared;
using DuneNetworkingUDP;
using DuneNetworkingInfrastructure;
using DuneNetworkingInfrastructure.Correlation;
using DuneNetworkingInfrastructure.Dispatch;
using DuneNetworkingInfrastructure.Packets;
using DuneNetworkingInfrastructure.Peers;

namespace DemoTests;

public sealed class AuthoritativeGameTests
{
    private sealed class TestClientApp
    {
        public readonly ConcurrentQueue<ShotFiredPacket> Shots = new();
        public readonly ConcurrentQueue<ObjectDamagedPacket> Damages = new();
        public readonly ConcurrentDictionary<int, (float X, float Y)> Visible = new();
        public SelfStatusPacket LastSelf;
        public int DespawnCount;

        public static PacketRegistry<TestClientApp> CreateRegistry() =>
            new PacketRegistry<TestClientApp>()
                .RegisterResponse<JoinResponse>()
                .Register<SelfStatusPacket>(static (ref SelfStatusPacket pkt, DunePeer<TestClientApp> peer) =>
                    peer.App.LastSelf = pkt)
                .Register<SpawnObjectPacket>(static (ref SpawnObjectPacket pkt, DunePeer<TestClientApp> peer) =>
                    peer.App.Visible[pkt.ObjectId] = (pkt.X, pkt.Y))
                .Register<BatchMoveObjectsPacket>(static (ref BatchMoveObjectsPacket pkt, DunePeer<TestClientApp> peer) =>
                {
                    if (pkt.Entries is null)
                    {
                        return;
                    }

                    for (int i = 0; i < pkt.Count; i++)
                    {
                        ObjectStateEntry e = pkt.Entries[i];
                        peer.App.Visible[e.ObjectId] = (e.X, e.Y);
                    }
                })
                .Register<ShotFiredPacket>(static (ref ShotFiredPacket pkt, DunePeer<TestClientApp> peer) =>
                    peer.App.Shots.Enqueue(pkt))
                .Register<ObjectDamagedPacket>(static (ref ObjectDamagedPacket pkt, DunePeer<TestClientApp> peer) =>
                    peer.App.Damages.Enqueue(pkt))
                .Register<DespawnObjectPacket>(static (ref DespawnObjectPacket pkt, DunePeer<TestClientApp> peer) =>
                {
                    peer.App.Visible.TryRemove(pkt.ObjectId, out _);
                    Interlocked.Increment(ref peer.App.DespawnCount);
                });
    }

    [Fact]
    public void WorldMap_IsDeterministic_HasSolidPerimeter_AndBlocksWallClippingAndRaycasts()
    {
        var mapA = new WorldMap(seed: 12345, tilesPerSide: 64, tileSize: 64);
        var mapB = new WorldMap(seed: 12345, tilesPerSide: 64, tileSize: 64);

        for (int ty = 0; ty < mapA.TilesPerSide; ty++)
        {
            for (int tx = 0; tx < mapA.TilesPerSide; tx++)
            {
                Assert.Equal(mapA.IsSolidTile(tx, ty), mapB.IsSolidTile(tx, ty));
            }
        }

        Assert.True(mapA.IsSolidTile(0, 0));
        Assert.True(mapA.IsSolidTile(63, 32));

        bool hit = mapA.RaycastWall(x0: 128f, y0: 160f, dirX: 0f, dirY: -1f, maxDist: 500f, out float hitDist);
        Assert.True(hit);
        Assert.InRange(hitDist, 95f, 97f);

        (float rx, float ry) = mapA.MoveWithSliding(x: 90f, y: 160f, dx: -500f, dy: 0f, radius: GameConstants.PlayerRadius);
        Assert.True(rx >= GameConstants.DefaultTileSize + GameConstants.PlayerRadius - 0.01f);
        Assert.Equal(160f, ry);
    }

    [Fact]
    public async Task AuthoritativeCombat_ClampsMovement_EnforcesCooldownAmmoAndLineOfSight_KillsAndRespawns()
    {
        var map = new WorldMap(GameConstants.DefaultMapSeed, 64, 64);
        var world = new GameWorld(map);
        using var serverPump = new ManualPumpDispatcher<GameWorld>();

        await using var server = new DuneServer<GameWorld>(
            world,
            GameWorld.CreateRegistry(),
            serverPump,
            new DuneServerOptions<GameWorld>
            {
                BindEndPoint = new IPEndPoint(IPAddress.Loopback, 0),
                Transport = new UdpNetworkHostOptions { MaxConnections = 16 },
                OnPeerDisconnected = (peer, _) => peer.App.OnPeerDisconnected(peer),
            });
        server.Start();

        await using var clientDisp = new ShardedWorkerDispatcher<TestClientApp>(workerCount: 2);
        var clientReg = TestClientApp.CreateRegistry();
        clientReg.Freeze();

        var appA = new TestClientApp();
        var appB = new TestClientApp();

        await using var clientA = new DuneClient<TestClientApp>(appA, clientReg, clientDisp, new DuneClientOptions<TestClientApp>
        {
            RemoteEndPoint = server.BoundEndPoint!,
            Reconnect = new ReconnectPolicy { Enabled = false },
        });
        await using var clientB = new DuneClient<TestClientApp>(appB, clientReg, clientDisp, new DuneClientOptions<TestClientApp>
        {
            RemoteEndPoint = server.BoundEndPoint!,
            Reconnect = new ReconnectPolicy { Enabled = false },
        });

        Assert.True((await clientA.ConnectAsync(TestContext.Current.CancellationToken)).IsSuccess);
        Assert.True((await clientB.ConnectAsync(TestContext.Current.CancellationToken)).IsSuccess);

        ValueTask<CorrelationResult<JoinResponse>> jA = clientA.SendRequestAsync<JoinRequest, JoinResponse>(new JoinRequest { Name = "Alice" }, TimeSpan.FromSeconds(5), cancellationToken: TestContext.Current.CancellationToken);
        ValueTask<CorrelationResult<JoinResponse>> jB = clientB.SendRequestAsync<JoinRequest, JoinResponse>(new JoinRequest { Name = "Bob" }, TimeSpan.FromSeconds(5), cancellationToken: TestContext.Current.CancellationToken);

        while (!jA.IsCompleted || !jB.IsCompleted)
        {
            serverPump.Pump();
            await Task.Delay(2, TestContext.Current.CancellationToken);
        }

        int idA = (await jA).Response.PlayerId;
        int idB = (await jB).Response.PlayerId;

        Assert.True(world.TryGetPlayer(idA, out GameWorld.PlayerEntity? pA));
        Assert.True(world.TryGetPlayer(idB, out GameWorld.PlayerEntity? pB));
        Assert.NotNull(pA);
        Assert.NotNull(pB);

        float openX = 128f;
        float openY = 128f;
        world.PlacePlayerForTest(pA, openX, openY);
        world.PlacePlayerForTest(pB, openX + 180f, openY);

        clientA.Send(new ActionIntentPacket { Seq = 1, MoveX = 127, MoveY = 0, AimAngleQ = 0, Flags = ActionFlags.Fire });
        await Task.Delay(15, TestContext.Current.CancellationToken);
        serverPump.Pump();
        world.Step(0.05);

        Assert.InRange(pA.X, openX + 11.5f, openX + 12.5f);
        Assert.Equal(1, world.TotalValidShots);
        Assert.Equal(1, world.TotalHits);
        Assert.Equal((byte)(GameConstants.MaxHp - GameConstants.ShotDamage), pB.Hp);

        clientA.Send(new ActionIntentPacket { Seq = 2, MoveX = 0, MoveY = 0, AimAngleQ = 0, Flags = ActionFlags.Fire });
        await Task.Delay(15, TestContext.Current.CancellationToken);
        serverPump.Pump();
        world.Step(0.05);
        Assert.Equal(1, world.TotalValidShots);
        Assert.Equal(1, world.TotalRejectedShots);

        for (int s = 3; s <= 5; s++)
        {
            world.Step(0.25);
            clientA.Send(new ActionIntentPacket { Seq = (uint)s, MoveX = 0, MoveY = 0, AimAngleQ = 0, Flags = ActionFlags.Fire });
            await Task.Delay(15, TestContext.Current.CancellationToken);
            serverPump.Pump();
            world.Step(0.05);
        }

        Assert.False(pB.Alive);
        Assert.Equal(1, pA.Kills);
        Assert.Equal(1, pB.Deaths);
        Assert.Equal(1, world.TotalKills);

        world.Step(GameConstants.RespawnDelaySeconds + 0.1);
        Assert.True(pB.Alive);
        Assert.Equal(GameConstants.MaxHp, pB.Hp);
        Assert.Equal(GameConstants.MaxAmmo, pB.Ammo);

        await Task.Delay(30, TestContext.Current.CancellationToken);
        Assert.False(appA.Shots.IsEmpty);
        Assert.Contains(appB.Damages, d => d.ObjectId == idB && d.Killed);

        await clientA.DisconnectAsync();
        await clientB.DisconnectAsync();
        await server.StopAsync(TestContext.Current.CancellationToken);
    }

    [Fact]
    public async Task MassiveMap_1000ConcurrentUdpPlayers_JoinMoveShootWithZeroDropsOrDeadlocks()
    {
        const int PlayerCount = 1_000;

        var map = new WorldMap(GameConstants.DefaultMapSeed, 256, 64);
        var world = new GameWorld(map);
        using var serverPump = new ManualPumpDispatcher<GameWorld>();
        long serverDrops = 0;

        await using var server = new DuneServer<GameWorld>(
            world,
            GameWorld.CreateRegistry(),
            serverPump,
            new DuneServerOptions<GameWorld>
            {
                BindEndPoint = new IPEndPoint(IPAddress.Loopback, 0),
                Transport = new UdpNetworkHostOptions
                {
                    MaxConnections = 1_500,
                    MaxDatagramBytes = UdpNetworkHostOptions.DefaultDatagramBytes,
                    ReaperInterval = TimeSpan.Zero,
                },
                Listener = new UdpListenerOptions { ReusePortSockets = 4 },
                CorrelationSweepInterval = TimeSpan.Zero,
                OnPeerDisconnected = (peer, _) => peer.App.OnPeerDisconnected(peer),
                OnPacketDropped = _ => Interlocked.Increment(ref serverDrops),
            });
        server.Start();

        await using var sharedBotDisp = new ShardedWorkerDispatcher<TestClientApp>(
            workerCount: Math.Clamp(Environment.ProcessorCount, 2, 8));
        var clientReg = TestClientApp.CreateRegistry();
        clientReg.Freeze();

        using var pumpStop = new CancellationTokenSource();
        Task serverLoop = Task.Run(async () =>
        {
            while (!pumpStop.IsCancellationRequested)
            {
                serverPump.Pump();
                world.Step(0.05);
                await Task.Delay(25);
            }
        }, CancellationToken.None);

        var clients = new DuneClient<TestClientApp>[PlayerCount];
        var connectGate = new SemaphoreSlim(64);
        Task[] connectTasks = new Task[PlayerCount];

        for (int i = 0; i < PlayerCount; i++)
        {
            int idx = i;
            connectTasks[i] = Task.Run(async () =>
            {
                await connectGate.WaitAsync(TestContext.Current.CancellationToken);
                try
                {
                    var app = new TestClientApp();
                    var c = new DuneClient<TestClientApp>(app, clientReg, sharedBotDisp, new DuneClientOptions<TestClientApp>
                    {
                        RemoteEndPoint = server.BoundEndPoint!,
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

                    UdpConnectResult res = await c.ConnectAsync(TestContext.Current.CancellationToken);
                    Assert.True(res.IsSuccess, $"Bot {idx} connect failed: {res.SocketError}");

                    CorrelationResult<JoinResponse> join = await c.SendRequestAsync<JoinRequest, JoinResponse>(
                        new JoinRequest { Name = $"B{idx}" },
                        TimeSpan.FromSeconds(10),
                        cancellationToken: TestContext.Current.CancellationToken);
                    Assert.True(join.IsSuccess && join.Response.Accepted, $"Bot {idx} join failed: {join.Failure}");
                    clients[idx] = c;
                }
                finally
                {
                    connectGate.Release();
                }
            }, TestContext.Current.CancellationToken);
        }

        await Task.WhenAll(connectTasks);
        Assert.Equal(PlayerCount, world.PlayerCount);

        for (int tick = 1; tick <= 5; tick++)
        {
            for (int i = 0; i < PlayerCount; i++)
            {
                sbyte mx = (sbyte)((i % 3) - 1);
                sbyte my = (sbyte)(((i / 3) % 3) - 1);
                short aim = AngleCodec.Quantize((i * 0.37f) + tick);
                ActionFlags flags = (tick == 1 || tick == 5) ? ActionFlags.Fire : ActionFlags.None;
                clients[i].Send(new ActionIntentPacket { Seq = (uint)tick, MoveX = mx, MoveY = my, AimAngleQ = aim, Flags = flags });
            }

            await Task.Delay(60, TestContext.Current.CancellationToken);
        }

        Assert.True(world.TotalValidShots >= PlayerCount / 2, $"Expected >= {PlayerCount / 2} valid shots, got {world.TotalValidShots}");
        Assert.Equal(0, Interlocked.Read(ref serverDrops));

        await Parallel.ForEachAsync(clients, new ParallelOptions { MaxDegreeOfParallelism = 64 }, async (c, _) =>
        {
            await c.DisposeAsync();
        });

        await Task.Delay(150, TestContext.Current.CancellationToken);
        serverPump.Pump();

        await pumpStop.CancelAsync();
        await serverLoop;
        await server.StopAsync(TestContext.Current.CancellationToken);
        serverPump.Pump(); // Drain any HostShutdown disconnect items enqueued during StopAsync.

        Assert.Equal(0, world.PlayerCount);
        Assert.Equal(0, server.ActivePeerCount);
    }
}
