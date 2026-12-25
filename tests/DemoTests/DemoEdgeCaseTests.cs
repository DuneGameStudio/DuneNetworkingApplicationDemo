using System.Collections.Concurrent;
using System.Net;
using System.Net.Sockets;
using DemoClient;
using DemoServer;
using DemoShared;
using DuneNetworkingUDP;
using DuneNetworkingInfrastructure;
using DuneNetworkingInfrastructure.Correlation;
using DuneNetworkingInfrastructure.Dispatch;
using DuneNetworkingInfrastructure.Packets;
using DuneNetworkingInfrastructure.Peers;

namespace DemoTests;

public sealed class DemoEdgeCaseTests
{
    private sealed class EdgeClientApp
    {
        public readonly ConcurrentQueue<SpawnObjectPacket> Spawns = new();
        public readonly ConcurrentQueue<DespawnObjectPacket> Despawns = new();
        public readonly ConcurrentQueue<ShotFiredPacket> Shots = new();
        public readonly ConcurrentQueue<BatchMoveObjectsPacket> Batches = new();
        public int SelfUpdates;

        public static PacketRegistry<EdgeClientApp> CreateRegistry() =>
            new PacketRegistry<EdgeClientApp>()
                .RegisterResponse<JoinResponse>()
                .Register<SelfStatusPacket>(static (ref SelfStatusPacket _, DunePeer<EdgeClientApp> peer) =>
                    Interlocked.Increment(ref peer.App.SelfUpdates))
                .Register<SpawnObjectPacket>(static (ref SpawnObjectPacket pkt, DunePeer<EdgeClientApp> peer) =>
                    peer.App.Spawns.Enqueue(pkt))
                .Register<BatchMoveObjectsPacket>(static (ref BatchMoveObjectsPacket pkt, DunePeer<EdgeClientApp> peer) =>
                    peer.App.Batches.Enqueue(pkt))
                .Register<ShotFiredPacket>(static (ref ShotFiredPacket pkt, DunePeer<EdgeClientApp> peer) =>
                    peer.App.Shots.Enqueue(pkt))
                .Register<ObjectDamagedPacket>(static (ref ObjectDamagedPacket _, DunePeer<EdgeClientApp> _) => { })
                .Register<DespawnObjectPacket>(static (ref DespawnObjectPacket pkt, DunePeer<EdgeClientApp> peer) =>
                    peer.App.Despawns.Enqueue(pkt));
    }

    [Fact]
    public void BatchMoveObjects_Full64Players_Fits_Inside_Default_Udp_Mtu_Even_Encrypted()
    {
        var entries = new ObjectStateEntry[GameConstants.MaxVisibleObjects];
        var pkt = new BatchMoveObjectsPacket { Entries = entries, Count = entries.Length };
        int wireBytes = 2 + pkt.GetMaxByteCount(); // PacketId(2) + Count(2) + 64 * 16
        Assert.Equal(1_028, wireBytes);
        Assert.True(wireBytes + 24 <= UdpNetworkHostOptions.DefaultDatagramBytes - 13);
    }

    [Fact]
    public void ClientState_Tracks_Join_Directives_And_InputSequence()
    {
        var state = new ClientState();
        state.ApplyJoin(new JoinResponse
        {
            Accepted = true,
            PlayerId = 7,
            MapSeed = GameConstants.DefaultMapSeed,
            TilesPerSide = 64,
            TileSize = 64,
            SpawnX = 128,
            SpawnY = 128,
            AoiRadius = 640,
            MaxAmmo = 12,
            MaxHp = 100,
        });

        Assert.Equal(7, state.MyPlayerId);
        ActionIntentPacket i1 = state.ConsumeNextIntent();
        ActionIntentPacket i2 = state.ConsumeNextIntent();
        Assert.True(i2.Seq > i1.Seq);
    }

    [Fact]
    public async Task GameWorld_DuplicateJoin_NameSanitize_ReplayIgnore_Reload_WallCover_And_AoiDespawn()
    {
        var ct = TestContext.Current.CancellationToken;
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
                OnPeerDisconnected = (peer, _) => peer.App.OnPeerDisconnected(peer),
            });
        server.Start();

        await using var clientDisp = new ShardedWorkerDispatcher<EdgeClientApp>(workerCount: 2);
        var cliReg = EdgeClientApp.CreateRegistry();
        cliReg.Freeze();

        var appA = new EdgeClientApp();
        var appB = new EdgeClientApp();

        await using var clientA = new DuneClient<EdgeClientApp>(appA, cliReg, clientDisp, new DuneClientOptions<EdgeClientApp>
        {
            RemoteEndPoint = server.BoundEndPoint!,
            Reconnect = new ReconnectPolicy { Enabled = false },
        });
        await using var clientB = new DuneClient<EdgeClientApp>(appB, cliReg, clientDisp, new DuneClientOptions<EdgeClientApp>
        {
            RemoteEndPoint = server.BoundEndPoint!,
            Reconnect = new ReconnectPolicy { Enabled = false },
        });

        Assert.True((await clientA.ConnectAsync(ct)).IsSuccess);
        Assert.True((await clientB.ConnectAsync(ct)).IsSuccess);

        // Blank name -> sanitized to P{id}; long name -> truncated to 16 chars.
        JoinResponse joinA1 = await JoinAsync(clientA, "   ", serverPump, ct);
        JoinResponse joinA2 = await JoinAsync(clientA, "SecondTry", serverPump, ct); // Duplicate join!
        JoinResponse joinB = await JoinAsync(clientB, "VeryLongPlayerNameExceedingLimit", serverPump, ct);

        Assert.Equal(joinA1.PlayerId, joinA2.PlayerId);
        Assert.Equal(2, world.PlayerCount);

        Assert.True(world.TryGetPlayer(joinA1.PlayerId, out GameWorld.PlayerEntity? pA));
        Assert.True(world.TryGetPlayer(joinB.PlayerId, out GameWorld.PlayerEntity? pB));
        Assert.Equal($"P{joinA1.PlayerId}", pA!.Name);
        Assert.Equal(16, pB!.Name.Length);

        // Place near north perimeter wall, clear spawn protect.
        world.PlacePlayerForTest(pA, 128f, 128f);
        world.PlacePlayerForTest(pB, 300f, 128f);

        // Replayed older, exact duplicate, AND Seq == 0 intent sequences must be ignored after first input.
        clientA.Send(new ActionIntentPacket { Seq = 10, MoveX = 0, MoveY = 0, AimAngleQ = 0, Flags = ActionFlags.None });
        await Task.Delay(15, ct);
        serverPump.Pump();
        clientA.Send(new ActionIntentPacket { Seq = 10, MoveX = 1, MoveY = 0, AimAngleQ = 0, Flags = ActionFlags.Fire });
        clientA.Send(new ActionIntentPacket { Seq = 9, MoveX = 1, MoveY = 0, AimAngleQ = 0, Flags = ActionFlags.Fire });
        clientA.Send(new ActionIntentPacket { Seq = 0, MoveX = 1, MoveY = 0, AimAngleQ = 0, Flags = ActionFlags.Fire });
        await Task.Delay(15, ct);
        serverPump.Pump();
        world.Step(0.05);
        Assert.Equal(10u, pA.LastInputSeq);
        Assert.Equal(0, world.TotalValidShots);

        // Reload at full ammo is a no-op.
        clientA.Send(new ActionIntentPacket { Seq = 11, Flags = ActionFlags.Reload });
        await Task.Delay(15, ct);
        serverPump.Pump();
        world.Step(0.05);
        Assert.False(pA.Reloading);

        // Shooting north into perimeter wall (angle = -PI/2) stops at wall and cannot hurt anyone.
        clientA.Send(new ActionIntentPacket { Seq = 12, AimAngleQ = AngleCodec.Quantize(-MathF.PI / 2f), Flags = ActionFlags.Fire });
        await Task.Delay(15, ct);
        serverPump.Pump();
        world.Step(0.05);
        Assert.Equal(1, world.TotalValidShots);
        Assert.Equal(0, world.TotalHits);
        Assert.Equal(GameConstants.MaxAmmo - 1, pA.Ammo);

        // Manual reload while partial ammo -> starts reload and rejects firing while reloading.
        clientA.Send(new ActionIntentPacket { Seq = 13, Flags = ActionFlags.Reload });
        await Task.Delay(15, ct);
        serverPump.Pump();
        world.Step(0.05);
        Assert.True(pA.Reloading);

        clientA.Send(new ActionIntentPacket { Seq = 14, Flags = ActionFlags.Fire });
        await Task.Delay(15, ct);
        serverPump.Pump();
        world.Step(0.05);
        Assert.Equal(1, world.TotalRejectedShots);

        world.Step(GameConstants.ReloadDurationSeconds + 0.1);
        Assert.False(pA.Reloading);
        Assert.Equal(GameConstants.MaxAmmo, pA.Ammo);

        // Move Bob outside AOI -> Alice receives DespawnReason.LeftAoi!
        world.PlacePlayerForTest(pB, 3_000f, 3_000f);
        world.Step(0.05);
        await Task.Delay(30, ct);
        Assert.Contains(appA.Despawns, d => d.ObjectId == pB.Id && d.Reason == DespawnReason.LeftAoi);

        // Bring Bob back into AOI then disconnect -> Alice receives DespawnReason.Disconnected!
        world.PlacePlayerForTest(pB, 250f, 128f);
        world.Step(0.05);
        await clientB.DisconnectAsync();
        await Task.Delay(50, ct);
        serverPump.Pump();
        world.Step(0.05);
        await Task.Delay(30, ct);
        Assert.Contains(appA.Despawns, d => d.ObjectId == pB.Id && d.Reason == DespawnReason.Disconnected);

        await clientA.DisconnectAsync();
        await server.StopAsync(TestContext.Current.CancellationToken);
    }

    [Fact]
    public async Task DualStack_DemoServer_Accepts_Localhost_DnsEndPoint()
    {
        var ct = TestContext.Current.CancellationToken;
        var map = new WorldMap(GameConstants.DefaultMapSeed, 64, 64);
        var world = new GameWorld(map);
        using var serverPump = new ManualPumpDispatcher<GameWorld>();

        await using var server = new DuneServer<GameWorld>(
            world,
            GameWorld.CreateRegistry(),
            serverPump,
            new DuneServerOptions<GameWorld>
            {
                BindEndPoint = new IPEndPoint(IPAddress.IPv6Any, 0),
                Listener = new UdpListenerOptions { DualMode = true },
                OnPeerDisconnected = (peer, _) => peer.App.OnPeerDisconnected(peer),
            });
        server.Start();

        await using var clientDisp = new ShardedWorkerDispatcher<EdgeClientApp>(workerCount: 1);
        var cliReg = EdgeClientApp.CreateRegistry();
        cliReg.Freeze();

        await using var client = new DuneClient<EdgeClientApp>(new EdgeClientApp(), cliReg, clientDisp, new DuneClientOptions<EdgeClientApp>
        {
            RemoteEndPoint = new DnsEndPoint("localhost", server.BoundEndPoint!.Port),
            Reconnect = new ReconnectPolicy { Enabled = false },
        });

        Assert.True((await client.ConnectAsync(ct)).IsSuccess);
        JoinResponse join = await JoinAsync(client, "LocalhostPlayer", serverPump, ct);
        Assert.True(join.Accepted);
        Assert.Equal(1, world.PlayerCount);

        // Verify BrowserBridge JSON escaping handles quotes, backslashes, and control characters cleanly.
        string escaped = DemoClient.BrowserBridge.EscapeJson("A\"B\\C\nD\r\t\0");
        using var parsed = System.Text.Json.JsonDocument.Parse($"\"{escaped}\"");
        Assert.Equal("A\"B\\C\nD\r\t\0", parsed.RootElement.GetString());

        await client.DisconnectAsync();
        await server.StopAsync(TestContext.Current.CancellationToken);
    }

    [Fact]
    public async Task Lossy_Reordering_Duplicating_Udp_Demo_Arena_Stays_Authoritative_And_DropFree()
    {
        var ct = TestContext.Current.CancellationToken;
        var map = new WorldMap(GameConstants.DefaultMapSeed, 64, 64);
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
                Transport = new UdpNetworkHostOptions { MaxConnections = 64, RequireHandshakeCookie = true },
                OnPeerDisconnected = (peer, _) => peer.App.OnPeerDisconnected(peer),
                OnPacketDropped = _ => Interlocked.Increment(ref serverDrops),
            });
        server.Start();

        await using var proxy = new LossyUdpProxy(server.BoundEndPoint!, loss: 0.15, reorder: 0.30, dup: 0.10, seed: 2026);
        await using var clientDisp = new ShardedWorkerDispatcher<EdgeClientApp>(workerCount: 2);
        var cliReg = EdgeClientApp.CreateRegistry();
        cliReg.Freeze();

        using var stopLoop = new CancellationTokenSource();
        Task tickTask = Task.Run(async () =>
        {
            while (!stopLoop.IsCancellationRequested)
            {
                serverPump.Pump();
                world.Step(0.05);
                await Task.Delay(30);
            }
        }, CancellationToken.None);

        const int PlayerCount = 12;
        var apps = new EdgeClientApp[PlayerCount];
        var clients = new DuneClient<EdgeClientApp>[PlayerCount];

        for (int i = 0; i < PlayerCount; i++)
        {
            apps[i] = new EdgeClientApp();
            clients[i] = new DuneClient<EdgeClientApp>(apps[i], cliReg, clientDisp, new DuneClientOptions<EdgeClientApp>
            {
                RemoteEndPoint = proxy.EndPoint,
                Transport = new UdpNetworkHostOptions { HandshakeRetryInterval = TimeSpan.FromMilliseconds(50) },
                Reconnect = new ReconnectPolicy { Enabled = false },
            });
            Assert.True((await clients[i].ConnectAsync(ct)).IsSuccess);
            // Over 15% lossy UDP, retry JoinRequest (idempotent on DemoServer!) just like a real UDP client.
            CorrelationResult<JoinResponse> join = default;
            for (int attempt = 0; attempt < 5 && !join.IsSuccess; attempt++)
            {
                join = await clients[i].SendRequestAsync<JoinRequest, JoinResponse>(
                    new JoinRequest { Name = $"Lossy{i}" },
                    TimeSpan.FromMilliseconds(750),
                    cancellationToken: ct);
            }

            Assert.True(join.IsSuccess && join.Response.Accepted, $"Client {i} failed to join after retries: {join.Failure}");
        }

        // Send movement + fire intents over 15% loss + 30% reorder + 10% dup!
        for (int tick = 1; tick <= 12; tick++)
        {
            for (int i = 0; i < PlayerCount; i++)
            {
                clients[i].Send(new ActionIntentPacket
                {
                    Seq = (uint)tick,
                    MoveX = (sbyte)((tick & 1) == 0 ? 1 : -1),
                    MoveY = 0,
                    AimAngleQ = AngleCodec.Quantize(tick * 0.5f),
                    Flags = (tick % 3 == 0) ? ActionFlags.Fire : ActionFlags.None,
                });
            }

            await Task.Delay(40, ct);
        }

        await Task.Delay(250, ct);
        Assert.Equal(0, Interlocked.Read(ref serverDrops));
        Assert.True(world.TotalValidShots > 0);
        Assert.All(apps, a => Assert.True(a.SelfUpdates > 0));

        await stopLoop.CancelAsync();
        await tickTask;

        foreach (DuneClient<EdgeClientApp> c in clients)
        {
            await c.DisposeAsync();
        }

        await server.StopAsync(TestContext.Current.CancellationToken);
    }

    private static async Task<JoinResponse> JoinAsync(DuneClient<EdgeClientApp> client, string name, ManualPumpDispatcher<GameWorld> serverPump, CancellationToken ct)
    {
        ValueTask<CorrelationResult<JoinResponse>> vt = client.SendRequestAsync<JoinRequest, JoinResponse>(
            new JoinRequest { Name = name },
            TimeSpan.FromSeconds(5),
            cancellationToken: ct);

        while (!vt.IsCompleted)
        {
            serverPump.Pump();
            await Task.Delay(2, ct);
        }

        CorrelationResult<JoinResponse> res = await vt;
        Assert.True(res.IsSuccess && res.Response.Accepted);
        return res.Response;
    }

    private sealed class LossyUdpProxy : IAsyncDisposable
    {
        private readonly Socket _sock;
        private readonly IPEndPoint _serverEp;
        private readonly CancellationTokenSource _cts = new();
        private readonly Task _loop;
        private readonly Random _rng;
        private readonly double _loss;
        private readonly double _reorder;
        private readonly double _dup;
        private readonly ConcurrentDictionary<ulong, IPEndPoint> _clientsBySession = new();
        private IPEndPoint? _lastClient;

        public LossyUdpProxy(IPEndPoint serverEp, double loss, double reorder, double dup, int seed)
        {
            _serverEp = serverEp;
            _loss = loss;
            _reorder = reorder;
            _dup = dup;
            _rng = new Random(seed);
            _sock = new Socket(AddressFamily.InterNetwork, SocketType.Dgram, ProtocolType.Udp);
            _sock.Bind(new IPEndPoint(IPAddress.Loopback, 0));
            EndPoint = (IPEndPoint)_sock.LocalEndPoint!;
            _loop = Task.Run(RunAsync, CancellationToken.None);
        }

        public IPEndPoint EndPoint { get; }

        private async Task RunAsync()
        {
            byte[] buf = new byte[2_048];
            EndPoint remote = new IPEndPoint(IPAddress.Any, 0);

            while (!_cts.IsCancellationRequested)
            {
                SocketReceiveFromResult res;
                try
                {
                    res = await _sock.ReceiveFromAsync(buf, SocketFlags.None, remote, _cts.Token).ConfigureAwait(false);
                }
                catch (OperationCanceledException) { break; }
                catch (ObjectDisposedException) { break; }

                var sender = (IPEndPoint)res.RemoteEndPoint;
                byte[] pkt = buf.AsSpan(0, res.ReceivedBytes).ToArray();
                bool fromServer = sender.Equals(_serverEp);

                IPEndPoint? dest;
                if (!fromServer)
                {
                    _lastClient = sender;
                    if (pkt.Length >= 9)
                    {
                        ulong sid = BitConverter.ToUInt64(pkt, 1);
                        if (sid != 0)
                        {
                            _clientsBySession[sid] = sender;
                        }
                    }

                    dest = _serverEp;
                }
                else
                {
                    ulong sid = pkt.Length >= 9 ? BitConverter.ToUInt64(pkt, 1) : 0;
                    dest = sid != 0 && _clientsBySession.TryGetValue(sid, out IPEndPoint? mapped)
                        ? mapped
                        : _lastClient;
                }

                if (dest is null)
                {
                    continue;
                }

                bool isCtrl = pkt.Length > 0 && pkt[0] is 0x01 or 0x02 or 0x03 or 0x04;
                if (isCtrl)
                {
                    if (fromServer && pkt[0] == 0x04 && pkt.Length >= 9)
                    {
                        ulong acceptSid = BitConverter.ToUInt64(pkt, 1);
                        if (acceptSid != 0)
                        {
                            _clientsBySession[acceptSid] = dest;
                        }
                    }

                    _sock.SendTo(pkt, dest);
                    continue;
                }

                if (_rng.NextDouble() < _loss)
                {
                    continue;
                }

                int copies = _rng.NextDouble() < _dup ? 2 : 1;
                for (int c = 0; c < copies; c++)
                {
                    if (c > 0 || _rng.NextDouble() < _reorder)
                    {
                        int ms = _rng.Next(5, 25);
                        _ = Task.Run(async () =>
                        {
                            try
                            {
                                await Task.Delay(ms, _cts.Token).ConfigureAwait(false);
                                _sock.SendTo(pkt, dest);
                            }
                            catch (OperationCanceledException) { }
                            catch (ObjectDisposedException) { }
                        }, CancellationToken.None);
                    }
                    else
                    {
                        _sock.SendTo(pkt, dest);
                    }
                }
            }
        }

        public async ValueTask DisposeAsync()
        {
            await _cts.CancelAsync().ConfigureAwait(false);
            _sock.Dispose();
            await _loop.ConfigureAwait(false);
            _cts.Dispose();
        }
    }
}
