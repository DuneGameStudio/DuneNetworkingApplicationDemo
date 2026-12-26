using System.Collections.Concurrent;
using System.Net;
using System.Net.Sockets;
using System.Net.WebSockets;
using System.Text;
using System.Text.Json;
using DemoClient;
using DemoServer;
using DemoShared;
using DuneNetworking;
using DuneNetworkingInfrastructure;
using DuneNetworkingInfrastructure.Correlation;
using DuneNetworkingInfrastructure.Dispatch;
using DuneNetworkingInfrastructure.Packets;
using DuneNetworkingInfrastructure.Peers;

namespace DemoTests;

public sealed class TcpDemoRegressionTests
{
    private sealed class TestClientApp
    {
        public readonly ConcurrentQueue<BatchMoveObjectsPacket> Batches = new();
        public readonly ConcurrentQueue<SelfStatusPacket> SelfStatuses = new();

        public static PacketRegistry<TestClientApp> CreateRegistry() =>
            new PacketRegistry<TestClientApp>()
                .RegisterResponse<JoinResponse>()
                .Register<SelfStatusPacket>(static (ref SelfStatusPacket pkt, DunePeer<TestClientApp> peer) =>
                    peer.App.SelfStatuses.Enqueue(pkt))
                .Register<SpawnObjectPacket>(static (ref SpawnObjectPacket _, DunePeer<TestClientApp> _) => { })
                .Register<BatchMoveObjectsPacket>(static (ref BatchMoveObjectsPacket pkt, DunePeer<TestClientApp> peer) =>
                    peer.App.Batches.Enqueue(pkt))
                .Register<ShotFiredPacket>(static (ref ShotFiredPacket _, DunePeer<TestClientApp> _) => { })
                .Register<ObjectDamagedPacket>(static (ref ObjectDamagedPacket _, DunePeer<TestClientApp> _) => { })
                .Register<DespawnObjectPacket>(static (ref DespawnObjectPacket _, DunePeer<TestClientApp> _) => { });
    }

    private static int GetFreeLoopbackPort()
    {
        using var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        return ((IPEndPoint)listener.LocalEndpoint).Port;
    }

    private static async Task<string> ReceiveTextMessageAsync(ClientWebSocket ws, CancellationToken ct)
    {
        byte[] buf = new byte[4_096];
        using var ms = new MemoryStream();
        while (true)
        {
            WebSocketReceiveResult result = await ws.ReceiveAsync(buf, ct);
            if (result.MessageType == WebSocketMessageType.Close)
            {
                throw new WebSocketException($"WebSocket closed unexpectedly: {result.CloseStatus}");
            }

            ms.Write(buf, 0, result.Count);
            if (result.EndOfMessage)
            {
                return Encoding.UTF8.GetString(ms.ToArray());
            }
        }
    }

    [Theory]
    [InlineData(0, 64)]
    [InlineData(15, 64)]
    [InlineData(24, 64)]
    [InlineData(1_040, 64)]
    [InlineData(64, 0)]
    [InlineData(64, -16)]
    public void WorldMap_RejectsInvalidBounds(int tilesPerSide, int tileSize)
    {
        Assert.Throws<ArgumentOutOfRangeException>(() => new WorldMap(1, tilesPerSide, tileSize));
    }

    [Fact]
    public void WorldMap_ChecksOverflow_AndSupportsMinAndMaxTilesPerSide()
    {
        Assert.Throws<OverflowException>(() => new WorldMap(1, 1_024, int.MaxValue));

        var minMap = new WorldMap(1, 16, 64);
        Assert.Equal(1_024, minMap.WorldSize);

        var maxMap = new WorldMap(1, 1_024, 64);
        Assert.Equal(65_536, maxMap.WorldSize);
    }

    [Theory]
    [InlineData(16, 1)]
    [InlineData(16, 3)]
    [InlineData(48, 7)]
    [InlineData(80, 12)]
    public void WorldMap_OddSectorCounts_NeverSpawnInsideSolidTile(int tilesPerSide, int seed)
    {
        var map = new WorldMap(seed, tilesPerSide, 64);
        uint rng = (uint)seed;
        for (int i = 0; i < 64; i++)
        {
            (float sx, float sy) = map.FindOpenSpawnPoint(ref rng);
            Assert.False(map.IsBlockedCircle(sx, sy, GameConstants.PlayerRadius), $"Blocked spawn ({sx}, {sy}) for tiles={tilesPerSide}, seed={seed}");
        }
    }

    [Fact]
    public void Protocol_NonFiniteAngle_AndBatchMoveBounds_AreGuarded()
    {
        Assert.Equal(0, AngleCodec.Quantize(float.NaN));
        Assert.Equal(0, AngleCodec.Quantize(float.PositiveInfinity));
        Assert.Equal(0, AngleCodec.Quantize(float.NegativeInfinity));

        Assert.Equal(9, default(ActionIntentPacket).GetMaxByteCount());

        byte[] buffer = new byte[256];
        var writer = new PacketWriter(buffer);

        var nullEntries = new BatchMoveObjectsPacket { Entries = null, Count = 0 };
        Assert.False(nullEntries.TryWrite(ref writer));

        writer = new PacketWriter(buffer);
        var negativeCount = new BatchMoveObjectsPacket { Entries = [], Count = -1 };
        Assert.False(negativeCount.TryWrite(ref writer));

        writer = new PacketWriter(buffer);
        var overflowLen = new BatchMoveObjectsPacket { Entries = new ObjectStateEntry[1], Count = 2 };
        Assert.False(overflowLen.TryWrite(ref writer));

        writer = new PacketWriter(buffer);
        var overUShort = new BatchMoveObjectsPacket { Entries = [], Count = ushort.MaxValue + 1 };
        Assert.False(overUShort.TryWrite(ref writer));

        writer = new PacketWriter(buffer);
        var emptyValid = new BatchMoveObjectsPacket { Entries = [], Count = 0 };
        Assert.True(emptyValid.TryWrite(ref writer));
    }

    [Fact]
    public async Task GameWorld_RejectsSeqZeroBeforeFirstNonZero_SanitizesNames_AndReplicatesSpawnProtectExpiry()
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
                Transport = new NetworkHostOptions { MaxConnections = 16 },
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

        Assert.True((await clientA.ConnectAsync(ct)).IsSuccess);
        Assert.True((await clientB.ConnectAsync(ct)).IsSuccess);

        // Direct check covers lone UTF-16 surrogates (which UTF-8 wire encoding would replace with U+FFFD).
        Assert.Equal("abcdefghijklmno", GameWorld.SanitizeName("\u200B\u202E\u0007\uD83D" + "abcdefghijklmno😀", 1));
        Assert.Equal("P99", GameWorld.SanitizeName("\u200B\uD83D\u0007\uDC00", 99));

        // Over the wire: control, format (ZWSP/RLO), and valid emoji surrogate pair at the 16-char boundary.
        string dirtyName = "\u200B\u202E\u0007" + "abcdefghijklmno😀";
        ValueTask<CorrelationResult<JoinResponse>> jA = clientA.SendRequestAsync<JoinRequest, JoinResponse>(new JoinRequest { Name = dirtyName }, TimeSpan.FromSeconds(5), ct);
        ValueTask<CorrelationResult<JoinResponse>> jB = clientB.SendRequestAsync<JoinRequest, JoinResponse>(new JoinRequest { Name = "\u200B\u202E" }, TimeSpan.FromSeconds(5), ct);
        while (!jA.IsCompleted || !jB.IsCompleted)
        {
            serverPump.Pump();
            await Task.Delay(2, ct);
        }

        int idA = (await jA).Response.PlayerId;
        int idB = (await jB).Response.PlayerId;
        Assert.True(world.TryGetPlayer(idA, out GameWorld.PlayerEntity? pA));
        Assert.True(world.TryGetPlayer(idB, out GameWorld.PlayerEntity? pB));
        Assert.NotNull(pA);
        Assert.NotNull(pB);

        // SanitizeName strips control/format/lone surrogates and does not split the emoji surrogate pair.
        Assert.Equal("abcdefghijklmno", pA.Name);
        Assert.Equal($"P{idB}", pB.Name);

        // Place A and B close together WITH spawn protection intact.
        world.PlacePlayerForTest(pA, 128f, 128f, clearSpawnProtection: false);
        world.PlacePlayerForTest(pB, 180f, 128f, clearSpawnProtection: false);

        // Seq == 0 BEFORE any nonzero Seq MUST be rejected (cannot fire or move).
        clientA.Send(new ActionIntentPacket { Seq = 0, MoveX = 1, MoveY = 0, AimAngleQ = 0, Flags = ActionFlags.Fire });
        clientA.Send(new ActionIntentPacket { Seq = 0, MoveX = 1, MoveY = 0, AimAngleQ = 0, Flags = ActionFlags.Fire });
        await Task.Delay(20, ct);
        serverPump.Pump();
        world.Step(0.05);

        Assert.False(pA.HasInputSeq);
        Assert.Equal(0, world.TotalValidShots);
        Assert.Equal(128f, pA.X);

        // First step spawns pB inside pA's AOI with SpawnProtected flag.
        await Task.Delay(20, ct);
        while (appA.Batches.TryDequeue(out _)) { }

        // Advance past spawn protection expiration without moving or aiming.
        world.Step(GameConstants.SpawnProtectionSeconds + 0.1);
        Assert.False(pB.WasSpawnProtected);
        Assert.True(pB.MovedOrChangedThisTick);

        await Task.Delay(30, ct);
        Assert.Contains(appA.Batches, batch =>
        {
            if (batch.Entries is null)
            {
                return false;
            }

            for (int i = 0; i < batch.Count; i++)
            {
                if (batch.Entries[i].ObjectId == idB && (batch.Entries[i].Flags & PlayerFlags.SpawnProtected) == 0)
                {
                    return true;
                }
            }

            return false;
        });

        // Out-of-order disconnect exercises O(1) ListIndex swap-remove.
        await clientA.DisconnectAsync();
        await Task.Delay(30, ct);
        serverPump.Pump();
        Assert.Equal(1, world.PlayerCount);

        await clientB.DisconnectAsync();
        await Task.Delay(30, ct);
        serverPump.Pump();
        Assert.Equal(0, world.PlayerCount);

        await server.StopAsync(ct);
    }

    [Fact]
    public async Task RayCircle_HitsPointBlankAndMaxRangeTargets()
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
                Transport = new NetworkHostOptions { MaxConnections = 8 },
                OnPeerDisconnected = (peer, _) => peer.App.OnPeerDisconnected(peer),
            });
        server.Start();

        await using var clientDisp = new ShardedWorkerDispatcher<TestClientApp>(workerCount: 2);
        var clientReg = TestClientApp.CreateRegistry();
        clientReg.Freeze();

        await using var clientA = new DuneClient<TestClientApp>(new TestClientApp(), clientReg, clientDisp, new DuneClientOptions<TestClientApp>
        {
            RemoteEndPoint = server.BoundEndPoint!,
            Reconnect = new ReconnectPolicy { Enabled = false },
        });
        await using var clientB = new DuneClient<TestClientApp>(new TestClientApp(), clientReg, clientDisp, new DuneClientOptions<TestClientApp>
        {
            RemoteEndPoint = server.BoundEndPoint!,
            Reconnect = new ReconnectPolicy { Enabled = false },
        });

        Assert.True((await clientA.ConnectAsync(ct)).IsSuccess);
        Assert.True((await clientB.ConnectAsync(ct)).IsSuccess);

        ValueTask<CorrelationResult<JoinResponse>> jA = clientA.SendRequestAsync<JoinRequest, JoinResponse>(new JoinRequest { Name = "Shooter" }, TimeSpan.FromSeconds(5), ct);
        ValueTask<CorrelationResult<JoinResponse>> jB = clientB.SendRequestAsync<JoinRequest, JoinResponse>(new JoinRequest { Name = "Target" }, TimeSpan.FromSeconds(5), ct);
        while (!jA.IsCompleted || !jB.IsCompleted)
        {
            serverPump.Pump();
            await Task.Delay(2, ct);
        }

        world.TryGetPlayer((await jA).Response.PlayerId, out GameWorld.PlayerEntity? shooter);
        world.TryGetPlayer((await jB).Response.PlayerId, out GameWorld.PlayerEntity? target);
        Assert.NotNull(shooter);
        Assert.NotNull(target);

        // Point-blank: target center is behind muzzle (muzzle = x + 22, target = x + 12 => proj = -10 >= -18).
        world.PlacePlayerForTest(shooter, 128f, 128f);
        world.PlacePlayerForTest(target, 140f, 128f);

        clientA.Send(new ActionIntentPacket { Seq = 1, MoveX = 0, MoveY = 0, AimAngleQ = 0, Flags = ActionFlags.Fire });
        await Task.Delay(20, ct);
        serverPump.Pump();
        world.Step(0.05);
        Assert.Equal(1, world.TotalHits);
        Assert.Equal((byte)(GameConstants.MaxHp - GameConstants.ShotDamage), target.Hp);

        // Max-range partial overlap: center is past muzzle+GunRange by 10 units (< PlayerRadius=18).
        // Use a wide clear row in sector (0,1)/(1,1) perimeter-adjacent open ring (y = 16*64 + 96 = 1120).
        float clearY = (16 * 64) + 96f;
        world.PlacePlayerForTest(shooter, 160f, clearY);
        world.PlacePlayerForTest(target, 160f + GameConstants.MuzzleOffset + GameConstants.GunRange + 10f, clearY);

        world.Step(0.25);
        clientA.Send(new ActionIntentPacket { Seq = 2, MoveX = 0, MoveY = 0, AimAngleQ = 0, Flags = ActionFlags.Fire });
        await Task.Delay(20, ct);
        serverPump.Pump();
        world.Step(0.05);
        Assert.Equal(2, world.TotalHits);
        Assert.Equal((byte)(GameConstants.MaxHp - (2 * GameConstants.ShotDamage)), target.Hp);

        await clientA.DisconnectAsync();
        await clientB.DisconnectAsync();
        await server.StopAsync(ct);
    }

    [Fact]
    public async Task BrowserBridge_EnforcesHttpMethods_Origin_FragmentedFrames_SizeCap_ConcurrentSends_MapChangeInit_AndIdempotentDispose()
    {
        var ct = TestContext.Current.CancellationToken;
        int port = GetFreeLoopbackPort();
        var state = new ClientState();
        state.ApplyJoin(new JoinResponse
        {
            Accepted = true,
            PlayerId = 7,
            MapSeed = 111,
            TilesPerSide = 32,
            TileSize = 64,
            SpawnX = float.NaN, // Verifies non-finite float guard in ApplyJoin/BuildStateJson.
            SpawnY = float.PositiveInfinity,
            AoiRadius = float.NaN,
            MaxAmmo = GameConstants.MaxAmmo,
            MaxHp = GameConstants.MaxHp,
        });

        var bridge = new BrowserBridge(port, state);
        bridge.Start();

        try
        {
            using var http = new HttpClient { BaseAddress = new Uri(bridge.Url) };

            using HttpResponseMessage getRoot = await http.GetAsync("/", ct);
            Assert.Equal(HttpStatusCode.OK, getRoot.StatusCode);
            string html = await getRoot.Content.ReadAsStringAsync(ct);
            Assert.Contains("Dune Authoritative 2D Arena", html, StringComparison.Ordinal);

            using var headReq = new HttpRequestMessage(HttpMethod.Head, "/");
            using HttpResponseMessage headRoot = await http.SendAsync(headReq, ct);
            Assert.Equal(HttpStatusCode.OK, headRoot.StatusCode);
            Assert.True(headRoot.Content.Headers.ContentLength > 0);
            Assert.Empty(await headRoot.Content.ReadAsByteArrayAsync(ct));

            using HttpResponseMessage notFound = await http.GetAsync("/does-not-exist", ct);
            Assert.Equal(HttpStatusCode.NotFound, notFound.StatusCode);

            using HttpResponseMessage methodNotAllowed = await http.PostAsync("/", new StringContent(""), ct);
            Assert.Equal(HttpStatusCode.MethodNotAllowed, methodNotAllowed.StatusCode);

            // Disallowed Origin must be rejected with 403.
            using (var badWs = new ClientWebSocket())
            {
                badWs.Options.SetRequestHeader("Origin", "http://evil.example");
                WebSocketException ex = await Assert.ThrowsAsync<WebSocketException>(() =>
                    badWs.ConnectAsync(new Uri($"ws://127.0.0.1:{port}/ws"), ct));
                Assert.Contains("403", ex.Message, StringComparison.Ordinal);
            }

            // Allowed Origin connects, receives init, accepts fragmented frames, survives concurrent sends, and resends init on map change.
            using (var ws = new ClientWebSocket())
            {
                ws.Options.SetRequestHeader("Origin", $"http://127.0.0.1:{port}");
                await ws.ConnectAsync(new Uri($"ws://127.0.0.1:{port}/ws"), ct);

                string initJson = await ReceiveTextMessageAsync(ws, ct);
                using (JsonDocument doc = JsonDocument.Parse(initJson))
                {
                    Assert.Equal("init", doc.RootElement.GetProperty("type").GetString());
                    Assert.Equal(111, doc.RootElement.GetProperty("mapSeed").GetInt32());
                }

                // Send fragmented text frame.
                byte[] part1 = Encoding.UTF8.GetBytes("{\"mx\":1,\"my\":0,");
                byte[] part2 = Encoding.UTF8.GetBytes("\"aim\":0.5,\"fire\":true,\"reload\":true}");
                await ws.SendAsync(part1, WebSocketMessageType.Text, endOfMessage: false, ct);
                await ws.SendAsync(part2, WebSocketMessageType.Text, endOfMessage: true, ct);

                ActionIntentPacket intent = default;
                for (int i = 0; i < 40; i++)
                {
                    await Task.Delay(10, ct);
                    intent = state.ConsumeNextIntent();
                    if ((intent.Flags & ActionFlags.Fire) != 0)
                    {
                        break;
                    }
                }

                Assert.Equal((sbyte)1, intent.MoveX);
                Assert.True((intent.Flags & ActionFlags.Fire) != 0);
                Assert.True((intent.Flags & ActionFlags.Reload) != 0);

                // Concurrent PushSnapshotAsync calls must not throw InvalidOperationException from overlapping WS sends.
                Task[] pushes = Enumerable.Range(0, 8).Select(_ => bridge.PushSnapshotAsync()).ToArray();
                await Task.WhenAll(pushes);

                bool sawState = false;
                for (int i = 0; i < 8; i++)
                {
                    string frame = await ReceiveTextMessageAsync(ws, ct);
                    using JsonDocument doc = JsonDocument.Parse(frame);
                    if (doc.RootElement.GetProperty("type").GetString() == "state")
                    {
                        sawState = true;
                        Assert.True(double.IsFinite(doc.RootElement.GetProperty("me").GetProperty("x").GetDouble()));
                        Assert.True(double.IsFinite(doc.RootElement.GetProperty("me").GetProperty("y").GetDouble()));
                    }
                }

                Assert.True(sawState);

                // Simulate reconnect with a different map seed -> PushSnapshotAsync must resend init.
                state.ApplyJoin(new JoinResponse
                {
                    Accepted = true,
                    PlayerId = 8,
                    MapSeed = 222,
                    TilesPerSide = 32,
                    TileSize = 64,
                    SpawnX = 128f,
                    SpawnY = 128f,
                    AoiRadius = GameConstants.AoiRadius,
                    MaxAmmo = GameConstants.MaxAmmo,
                    MaxHp = GameConstants.MaxHp,
                });

                await bridge.PushSnapshotAsync();
                string nextInit = await ReceiveTextMessageAsync(ws, ct);
                using (JsonDocument doc = JsonDocument.Parse(nextInit))
                {
                    Assert.Equal("init", doc.RootElement.GetProperty("type").GetString());
                    Assert.Equal(222, doc.RootElement.GetProperty("mapSeed").GetInt32());
                }

                string nextState = await ReceiveTextMessageAsync(ws, ct);
                using (JsonDocument doc = JsonDocument.Parse(nextState))
                {
                    Assert.Equal("state", doc.RootElement.GetProperty("type").GetString());
                    Assert.Equal(8, doc.RootElement.GetProperty("me").GetProperty("id").GetInt32());
                }

                // Oversized text frame (> 4 KiB) must close with MessageTooBig.
                byte[] oversized = Encoding.UTF8.GetBytes(new string('a', 4_097));
                await ws.SendAsync(oversized, WebSocketMessageType.Text, endOfMessage: true, ct);

                byte[] closeBuf = new byte[256];
                WebSocketReceiveResult closeRes = await ws.ReceiveAsync(closeBuf, ct);
                Assert.Equal(WebSocketMessageType.Close, closeRes.MessageType);
                Assert.Equal(WebSocketCloseStatus.MessageTooBig, closeRes.CloseStatus);
            }

            // Connect another active socket with empty Origin and dispose while active, then dispose again (idempotent).
            using var activeWs = new ClientWebSocket();
            await activeWs.ConnectAsync(new Uri($"ws://127.0.0.1:{port}/ws"), ct);
            _ = await ReceiveTextMessageAsync(activeWs, ct);

            await bridge.DisposeAsync();
            await bridge.DisposeAsync();
        }
        finally
        {
            await bridge.DisposeAsync();
        }
    }
}
