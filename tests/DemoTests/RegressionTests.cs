using System.Net;
using System.Net.Http;
using System.Net.Sockets;
using System.Net.WebSockets;
using System.Text;
using System.Text.Json;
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

public sealed class RegressionTests
{
    private sealed class BatchTestApp
    {
        public readonly Lock Lock = new();
        public readonly List<SpawnObjectPacket> Spawns = [];
        public readonly List<BatchMoveObjectsPacket> Batches = [];
        public readonly List<DespawnObjectPacket> Despawns = [];
        public readonly List<SelfStatusPacket> SelfStatuses = [];

        public static PacketRegistry<BatchTestApp> CreateRegistry() =>
            new PacketRegistry<BatchTestApp>()
                .RegisterResponse<JoinResponse>()
                .Register<SelfStatusPacket>(static (ref SelfStatusPacket pkt, DunePeer<BatchTestApp> peer) =>
                {
                    using (peer.App.Lock.EnterScope())
                    {
                        peer.App.SelfStatuses.Add(pkt);
                    }
                })
                .Register<SpawnObjectPacket>(static (ref SpawnObjectPacket pkt, DunePeer<BatchTestApp> peer) =>
                {
                    using (peer.App.Lock.EnterScope())
                    {
                        peer.App.Spawns.Add(pkt);
                    }
                })
                .Register<BatchMoveObjectsPacket>(static (ref BatchMoveObjectsPacket pkt, DunePeer<BatchTestApp> peer) =>
                {
                    using (peer.App.Lock.EnterScope())
                    {
                        peer.App.Batches.Add(pkt);
                    }
                })
                .Register<ShotFiredPacket>(static (ref ShotFiredPacket _, DunePeer<BatchTestApp> _) => { })
                .Register<ObjectDamagedPacket>(static (ref ObjectDamagedPacket _, DunePeer<BatchTestApp> _) => { })
                .Register<DespawnObjectPacket>(static (ref DespawnObjectPacket pkt, DunePeer<BatchTestApp> peer) =>
                {
                    using (peer.App.Lock.EnterScope())
                    {
                        peer.App.Despawns.Add(pkt);
                    }
                });
    }

    [Fact]
    public void WorldMap_Validates_Bounds_And_OddSectorSpawn_Is_Open()
    {
        Assert.Throws<ArgumentOutOfRangeException>(() => new WorldMap(1, tilesPerSide: 0, tileSize: 64));
        Assert.Throws<ArgumentOutOfRangeException>(() => new WorldMap(1, tilesPerSide: 24, tileSize: 64));
        Assert.Throws<ArgumentOutOfRangeException>(() => new WorldMap(1, tilesPerSide: 1_040, tileSize: 64));
        Assert.Throws<ArgumentOutOfRangeException>(() => new WorldMap(1, tilesPerSide: 16, tileSize: 0));
        Assert.Throws<ArgumentOutOfRangeException>(() => new WorldMap(1, tilesPerSide: 16, tileSize: 4));

        // 1x1 and 3x3 odd sector counts must always return a non-blocked spawn point.
        foreach (int tiles in new[] { 16, 48, 80 })
        {
            var map = new WorldMap(seed: 42, tilesPerSide: tiles, tileSize: 64);
            uint rng = 123u;
            for (int i = 0; i < 32; i++)
            {
                (float sx, float sy) = map.FindOpenSpawnPoint(ref rng);
                Assert.False(map.IsBlockedCircle(sx, sy, GameConstants.PlayerRadius));
            }
        }
    }

    [Fact]
    public void Protocol_Guards_NonFinite_Angles_And_Invalid_BatchMove_Bounds()
    {
        Assert.Equal((short)0, AngleCodec.Quantize(float.NaN));
        Assert.Equal((short)0, AngleCodec.Quantize(float.PositiveInfinity));
        Assert.Equal((short)0, AngleCodec.Quantize(float.NegativeInfinity));

        byte[] buf = new byte[128];
        var writer = new PacketWriter(buf);

        var nullEntries = new BatchMoveObjectsPacket { Entries = null, Count = 0 };
        Assert.False(nullEntries.TryWrite(ref writer));

        var negCount = new BatchMoveObjectsPacket { Entries = new ObjectStateEntry[2], Count = -1 };
        Assert.False(negCount.TryWrite(ref writer));

        var overCount = new BatchMoveObjectsPacket { Entries = new ObjectStateEntry[2], Count = 3 };
        Assert.False(overCount.TryWrite(ref writer));
    }

    [Fact]
    public async Task GameWorld_Rejects_FirstPacket_SeqZero_And_Replicates_SpawnProtect_Expiry()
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

        await using var clientDisp = new ShardedWorkerDispatcher<BatchTestApp>(workerCount: 2);
        var cliReg = BatchTestApp.CreateRegistry();
        cliReg.Freeze();

        var appA = new BatchTestApp();
        var appB = new BatchTestApp();
        await using var clientA = new DuneClient<BatchTestApp>(appA, cliReg, clientDisp, new DuneClientOptions<BatchTestApp>
        {
            RemoteEndPoint = server.BoundEndPoint!,
            Reconnect = new ReconnectPolicy { Enabled = false },
        });
        await using var clientB = new DuneClient<BatchTestApp>(appB, cliReg, clientDisp, new DuneClientOptions<BatchTestApp>
        {
            RemoteEndPoint = server.BoundEndPoint!,
            Reconnect = new ReconnectPolicy { Enabled = false },
        });

        Assert.True((await clientA.ConnectAsync(ct)).IsSuccess);
        Assert.True((await clientB.ConnectAsync(ct)).IsSuccess);

        JoinResponse joinA = await JoinAsync(clientA, "A\u202EB\u200BC", serverPump, ct); // Bidi + ZWSP stripped
        JoinResponse joinB = await JoinAsync(clientB, "123456789012345😀", serverPump, ct); // 15 ASCII + 2-char emoji -> must NOT split surrogate pair!

        Assert.True(world.TryGetPlayer(joinA.PlayerId, out GameWorld.PlayerEntity? pA));
        Assert.True(world.TryGetPlayer(joinB.PlayerId, out GameWorld.PlayerEntity? pB));
        Assert.Equal("ABC", pA!.Name);
        Assert.Equal(15, pB!.Name.Length);
        Assert.False(char.IsHighSurrogate(pB.Name[^1]));

        // First-ever intent with Seq == 0 must be rejected outright.
        clientA.Send(new ActionIntentPacket { Seq = 0, MoveX = 1, MoveY = 0, Flags = ActionFlags.Fire });
        await Task.Delay(20, ct);
        serverPump.Pump();
        world.Step(0.05);
        Assert.False(pA.HasInputSeq);
        Assert.Equal(0u, pA.LastInputSeq);
        Assert.Equal(0, world.TotalValidShots);

        // Place Alice and Bob near each other while still spawn-protected.
        world.PlacePlayerForTest(pA, 200f, 200f, clearSpawnProtection: false);
        world.PlacePlayerForTest(pB, 250f, 200f, clearSpawnProtection: false);
        world.Step(0.05); // Initial spawn replication (both SpawnProtected)
        await Task.Delay(25, ct);

        lock (appA.Lock)
        {
            Assert.Contains(appA.Spawns, s => s.ObjectId == pB.Id && (s.Flags & PlayerFlags.SpawnProtected) != 0);
        }

        // Advance past SpawnProtectionSeconds without moving/aiming -> expiration must replicate cleared flag.
        world.Step(GameConstants.SpawnProtectionSeconds + 0.1);
        await Task.Delay(35, ct);

        bool sawUnprotectedUpdate = false;
        using (appA.Lock.EnterScope())
        {
            sawUnprotectedUpdate = appA.Batches.Any(b =>
            {
                if (b.Entries is null)
                {
                    return false;
                }

                for (int i = 0; i < b.Count; i++)
                {
                    ObjectStateEntry e = b.Entries[i];
                    if (e.ObjectId == pB.Id && (e.Flags & PlayerFlags.SpawnProtected) == 0)
                    {
                        return true;
                    }
                }

                return false;
            });
            sawUnprotectedUpdate |= appA.Spawns.Skip(1).Any(s => s.ObjectId == pB.Id && (s.Flags & PlayerFlags.SpawnProtected) == 0);
        }

        Assert.True(sawUnprotectedUpdate, "Expected SpawnProtected expiration to replicate to observer.");

        await clientA.DisconnectAsync();
        await clientB.DisconnectAsync();
        await server.StopAsync(ct);
    }

    [Fact]
    public async Task GameWorld_RayCircle_Hits_PointBlank_And_MaxRange()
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

        await using var clientDisp = new ShardedWorkerDispatcher<BatchTestApp>(workerCount: 2);
        var cliReg = BatchTestApp.CreateRegistry();
        cliReg.Freeze();

        await using var clientA = new DuneClient<BatchTestApp>(new BatchTestApp(), cliReg, clientDisp, new DuneClientOptions<BatchTestApp>
        {
            RemoteEndPoint = server.BoundEndPoint!,
            Reconnect = new ReconnectPolicy { Enabled = false },
        });
        await using var clientB = new DuneClient<BatchTestApp>(new BatchTestApp(), cliReg, clientDisp, new DuneClientOptions<BatchTestApp>
        {
            RemoteEndPoint = server.BoundEndPoint!,
            Reconnect = new ReconnectPolicy { Enabled = false },
        });

        Assert.True((await clientA.ConnectAsync(ct)).IsSuccess);
        Assert.True((await clientB.ConnectAsync(ct)).IsSuccess);

        JoinResponse jA = await JoinAsync(clientA, "Shooter", serverPump, ct);
        JoinResponse jB = await JoinAsync(clientB, "Target", serverPump, ct);
        Assert.True(world.TryGetPlayer(jA.PlayerId, out GameWorld.PlayerEntity? pA));
        Assert.True(world.TryGetPlayer(jB.PlayerId, out GameWorld.PlayerEntity? pB));

        // 1. Point-blank: target center is 10 units ahead of shooter (behind the 22-unit muzzle origin, proj = -12, within radius 18!).
        world.PlacePlayerForTest(pA!, 128f, 128f);
        world.PlacePlayerForTest(pB!, 138f, 128f);
        clientA.Send(new ActionIntentPacket { Seq = 1, AimAngleQ = 0, Flags = ActionFlags.Fire });
        await Task.Delay(15, ct);
        serverPump.Pump();
        world.Step(0.05);
        Assert.Equal(1, world.TotalHits);

        // 2. Max-range grazing: target center is 10 units beyond GunRange from muzzle (proj = GunRange + 10, front edge at GunRange - 8).
        float targetX = 128f + GameConstants.MuzzleOffset + GameConstants.GunRange + 10f;
        // Find an unobstructed horizontal lane using the deterministic map.
        float laneY = 128f;
        for (int ty = 2; ty < 60; ty++)
        {
            float candidateY = (ty + 0.5f) * map.TileSize;
            if (!map.RaycastWall(128f, candidateY, 1f, 0f, GameConstants.MuzzleOffset + GameConstants.GunRange + 32f, out _))
            {
                laneY = candidateY;
                break;
            }
        }

        world.PlacePlayerForTest(pA!, 128f, laneY);
        world.PlacePlayerForTest(pB!, targetX, laneY);
        world.Step(GameConstants.FireCooldownSeconds + 0.05);
        clientA.Send(new ActionIntentPacket { Seq = 2, AimAngleQ = 0, Flags = ActionFlags.Fire });
        await Task.Delay(15, ct);
        serverPump.Pump();
        world.Step(0.05);
        Assert.Equal(2, world.TotalHits);

        await clientA.DisconnectAsync();
        await clientB.DisconnectAsync();
        await server.StopAsync(ct);
    }

    [Fact]
    public async Task ClientState_Expires_Ghost_Objects_And_Repeats_Reload_Until_Confirmed()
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

        var stateA = new ClientState();
        var stateB = new ClientState();
        using var dispA = new ManualPumpDispatcher<ClientState>();
        using var dispB = new ManualPumpDispatcher<ClientState>();
        var reg = ClientState.CreateRegistry();

        await using var clientA = new DuneClient<ClientState>(stateA, reg, dispA, new DuneClientOptions<ClientState>
        {
            RemoteEndPoint = server.BoundEndPoint!,
            Reconnect = new ReconnectPolicy { Enabled = false },
        });
        await using var clientB = new DuneClient<ClientState>(stateB, reg, dispB, new DuneClientOptions<ClientState>
        {
            RemoteEndPoint = server.BoundEndPoint!,
            Reconnect = new ReconnectPolicy { Enabled = false },
        });

        Assert.True((await clientA.ConnectAsync(ct)).IsSuccess);
        Assert.True((await clientB.ConnectAsync(ct)).IsSuccess);

        JoinResponse jA = await JoinClientAsync(clientA, dispA, "Alpha", serverPump, ct);
        JoinResponse jB = await JoinClientAsync(clientB, dispB, "Beta", serverPump, ct);
        Assert.True(stateA.ApplyJoin(jA));
        Assert.True(stateB.ApplyJoin(jB));

        Assert.True(world.TryGetPlayer(jA.PlayerId, out GameWorld.PlayerEntity? pA));
        Assert.True(world.TryGetPlayer(jB.PlayerId, out GameWorld.PlayerEntity? pB));
        world.PlacePlayerForTest(pA!, 200f, 200f);
        world.PlacePlayerForTest(pB!, 260f, 200f);

        // Server replicates spawn + self in one batch.
        world.Step(0.05);
        await Task.Delay(25, ct);
        dispA.Pump();
        Assert.True(stateA.Objects.ContainsKey(jB.PlayerId));

        // Ghost expiry: advance client clock beyond RemoteObjectExpirySeconds with no refresh.
        stateA.AdvanceClock(GameConstants.RemoteObjectExpirySeconds + 0.25);
        Assert.Empty(stateA.Objects);

        // Periodic full-AOI refresh heals dropped spawns/ghosts within FullRefreshIntervalTicks.
        for (int t = 0; t < GameConstants.FullRefreshIntervalTicks; t++)
        {
            world.Step(0.05);
        }

        await Task.Delay(30, ct);
        dispA.Pump();
        Assert.True(stateA.Objects.ContainsKey(jB.PlayerId));
        Assert.Equal("Beta", stateA.Objects[jB.PlayerId].Name);

        // Shoot once so ammo < MaxAmmo, wait for SelfStatus, then verify Reload repeats across intents.
        clientA.Send(new ActionIntentPacket { Seq = 1, AimAngleQ = 0, Flags = ActionFlags.Fire });
        await Task.Delay(15, ct);
        serverPump.Pump();
        world.Step(0.05);
        await Task.Delay(20, ct);
        dispA.Pump();
        Assert.True(stateA.MyAmmo < stateA.MaxAmmo);

        stateA.SetBrowserInput(0, 0, 0f, fire: false, reload: true);
        ActionIntentPacket r1 = stateA.ConsumeNextIntent();
        ActionIntentPacket r2 = stateA.ConsumeNextIntent();
        Assert.True((r1.Flags & ActionFlags.Reload) != 0);
        Assert.True((r2.Flags & ActionFlags.Reload) != 0);

        await clientA.DisconnectAsync();
        await clientB.DisconnectAsync();
        await server.StopAsync(ct);
    }

    [Fact]
    public async Task BrowserBridge_Enforces_HttpGuards_Origin_FragmentedFrames_MessageLimit_And_ConcurrentSends()
    {
        var ct = TestContext.Current.CancellationToken;
        int webPort = GetFreeTcpPort();
        var state = new ClientState();
        state.ApplyJoin(new JoinResponse
        {
            Accepted = true,
            PlayerId = 1,
            MapSeed = 111,
            TilesPerSide = 32,
            TileSize = 64,
            SpawnX = 128,
            SpawnY = 128,
            AoiRadius = 640,
            MaxHp = 100,
            MaxAmmo = 12,
        });

        await using var bridge = new BrowserBridge(webPort, state);
        bridge.Start();

        using var http = new HttpClient { BaseAddress = new Uri(bridge.Url) };

        // GET / -> 200 HTML
        using HttpResponseMessage getRes = await http.GetAsync("/", ct);
        Assert.Equal(HttpStatusCode.OK, getRes.StatusCode);

        // HEAD / -> 200 empty body (no ProtocolViolationException)
        using var headReq = new HttpRequestMessage(HttpMethod.Head, "/");
        using HttpResponseMessage headRes = await http.SendAsync(headReq, ct);
        Assert.Equal(HttpStatusCode.OK, headRes.StatusCode);
        Assert.Empty(await headRes.Content.ReadAsByteArrayAsync(ct));

        // GET /unknown -> 404
        using HttpResponseMessage notFoundRes = await http.GetAsync("/unknown", ct);
        Assert.Equal(HttpStatusCode.NotFound, notFoundRes.StatusCode);

        // POST / -> 405 Method Not Allowed
        using HttpResponseMessage methodRes = await http.PostAsync("/", content: null, ct);
        Assert.Equal(HttpStatusCode.MethodNotAllowed, methodRes.StatusCode);

        // Disallowed Origin on /ws -> rejected
        using (var badWs = new ClientWebSocket())
        {
            badWs.Options.SetRequestHeader("Origin", "http://evil.example");
            await Assert.ThrowsAsync<WebSocketException>(() => badWs.ConnectAsync(new Uri($"ws://127.0.0.1:{webPort}/ws"), ct));
        }

        // Valid Origin on /ws: receives init(111), supports fragmented text frame, concurrent sends, and map-change init resend.
        using (var ws = new ClientWebSocket())
        {
            ws.Options.SetRequestHeader("Origin", $"http://127.0.0.1:{webPort}");
            await ws.ConnectAsync(new Uri($"ws://127.0.0.1:{webPort}/ws"), ct);

            string initMsg1 = await ReceiveTextAsync(ws, ct);
            using (JsonDocument doc = JsonDocument.Parse(initMsg1))
            {
                Assert.Equal("init", doc.RootElement.GetProperty("type").GetString());
                Assert.Equal(111, doc.RootElement.GetProperty("mapSeed").GetInt32());
            }

            // Fragmented input JSON across 2 WS frames.
            byte[] part1 = Encoding.UTF8.GetBytes("{\"mx\":1,\"my\":0,");
            byte[] part2 = Encoding.UTF8.GetBytes("\"aim\":0.5,\"fire\":true,\"reload\":false}");
            await ws.SendAsync(part1, WebSocketMessageType.Text, endOfMessage: false, ct);
            await ws.SendAsync(part2, WebSocketMessageType.Text, endOfMessage: true, ct);

            ActionIntentPacket received = default;
            for (int i = 0; i < 40; i++)
            {
                received = state.ConsumeNextIntent();
                if (received.MoveX == 1 && (received.Flags & ActionFlags.Fire) != 0)
                {
                    break;
                }

                await Task.Delay(10, ct);
            }

            Assert.Equal((sbyte)1, received.MoveX);
            Assert.True((received.Flags & ActionFlags.Fire) != 0);

            // Change map seed and fire concurrent PushSnapshotAsync calls -> must serialize cleanly and resend init(222).
            state.ApplyJoin(new JoinResponse
            {
                Accepted = true,
                PlayerId = 2,
                MapSeed = 222,
                TilesPerSide = 32,
                TileSize = 64,
                SpawnX = 128,
                SpawnY = 128,
                AoiRadius = 640,
                MaxHp = 100,
                MaxAmmo = 12,
            });

            Task[] pushes = Enumerable.Range(0, 8).Select(_ => bridge.PushSnapshotAsync()).ToArray();
            await Task.WhenAll(pushes);

            bool sawNewInit = false;
            bool sawState = false;
            for (int i = 0; i < 20 && (!sawNewInit || !sawState); i++)
            {
                string text = await ReceiveTextAsync(ws, ct);
                using JsonDocument doc = JsonDocument.Parse(text);
                string? type = doc.RootElement.GetProperty("type").GetString();
                if (type == "init" && doc.RootElement.GetProperty("mapSeed").GetInt32() == 222)
                {
                    sawNewInit = true;
                }
                else if (type == "state")
                {
                    sawState = true;
                }
            }

            Assert.True(sawNewInit, "Expected init resend after map seed changed on reconnect.");
            Assert.True(sawState, "Expected state snapshot after init resend.");

            // Oversized message (> 4 KiB) -> closed with MessageTooBig.
            byte[] tooBig = new byte[5_000];
            Array.Fill(tooBig, (byte)'x');
            await ws.SendAsync(tooBig, WebSocketMessageType.Text, endOfMessage: true, ct);

            byte[] closeDrain = new byte[256];
            WebSocketCloseStatus? closeStatus = null;
            for (int i = 0; i < 30; i++)
            {
                WebSocketReceiveResult r = await ws.ReceiveAsync(closeDrain, ct);
                if (r.MessageType == WebSocketMessageType.Close)
                {
                    closeStatus = r.CloseStatus;
                    break;
                }
            }

            Assert.Equal(WebSocketCloseStatus.MessageTooBig, closeStatus);
        }

        // Idempotent DisposeAsync
        await bridge.DisposeAsync();
        await bridge.DisposeAsync();
    }

    private static int GetFreeTcpPort()
    {
        using var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        return ((IPEndPoint)listener.LocalEndpoint).Port;
    }

    private static async Task<string> ReceiveTextAsync(ClientWebSocket ws, CancellationToken ct)
    {
        byte[] buf = new byte[4_096];
        using var ms = new MemoryStream();
        while (true)
        {
            WebSocketReceiveResult res = await ws.ReceiveAsync(buf, ct);
            if (res.MessageType == WebSocketMessageType.Close)
            {
                return string.Empty;
            }

            ms.Write(buf, 0, res.Count);
            if (res.EndOfMessage)
            {
                return Encoding.UTF8.GetString(ms.ToArray());
            }
        }
    }

    private static async Task<JoinResponse> JoinAsync(
        DuneClient<BatchTestApp> client,
        string name,
        ManualPumpDispatcher<GameWorld> serverPump,
        CancellationToken ct)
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

    private static async Task<JoinResponse> JoinClientAsync(
        DuneClient<ClientState> client,
        ManualPumpDispatcher<ClientState> clientPump,
        string name,
        ManualPumpDispatcher<GameWorld> serverPump,
        CancellationToken ct)
    {
        ValueTask<CorrelationResult<JoinResponse>> vt = client.SendRequestAsync<JoinRequest, JoinResponse>(
            new JoinRequest { Name = name },
            TimeSpan.FromSeconds(5),
            cancellationToken: ct);

        while (!vt.IsCompleted)
        {
            serverPump.Pump();
            clientPump.Pump();
            await Task.Delay(2, ct);
        }

        CorrelationResult<JoinResponse> res = await vt;
        Assert.True(res.IsSuccess && res.Response.Accepted);
        return res.Response;
    }
}
