using System.Globalization;
using DemoShared;
using DuneNetworkingUDP;
using DuneNetworkingInfrastructure.Packets;
using DuneNetworkingInfrastructure.Peers;

namespace DemoServer;

/// <summary>
/// Single-threaded server-authoritative 2D world driven by <c>ManualPumpDispatcher&lt;GameWorld&gt;</c>.
/// Zero locks are required inside the simulation because every join, action intent, and disconnect
/// executes sequentially on the game tick thread.
/// </summary>
public sealed class GameWorld
{
    private const int MaxReplicationBatchBytes = 1_100;

    private readonly int _gridSide;
    private readonly List<PlayerEntity>[] _grid;
    private readonly Dictionary<int, PlayerEntity> _players = [];
    private readonly List<PlayerEntity> _playerList = [];

    // Reusable per-tick scratch buffers (0 steady-state heap allocations).
    private readonly List<PlayerEntity> _nearbyScratch = new(128);
    private readonly List<SpawnObjectPacket> _spawnScratch = new(GameConstants.MaxVisibleObjects);
    private readonly List<int> _despawnScratch = new(128);
    private readonly HashSet<int> _visibleIdScratch = new(128);
    private readonly ObjectStateEntry[] _moveBatchScratch = new ObjectStateEntry[GameConstants.MaxVisibleObjects];

    private uint _rng = 0x9E37_79B9u;
    private int _nextPlayerId = 1;
    private long _tickCount;
    private double _simTime;

    public GameWorld(WorldMap map)
    {
        Map = map;
        _gridSide = (map.WorldSize + GameConstants.SpatialCellSize - 1) / GameConstants.SpatialCellSize;
        _grid = new List<PlayerEntity>[_gridSide * _gridSide];
        for (int i = 0; i < _grid.Length; i++)
        {
            _grid[i] = [];
        }
    }

    public WorldMap Map { get; }

    public int PlayerCount => _players.Count;

    public long TotalValidShots { get; private set; }

    public long TotalRejectedShots { get; private set; }

    public long TotalHits { get; private set; }

    public long TotalKills { get; private set; }

    public double SimTimeSeconds => _simTime;

    public static PacketRegistry<GameWorld> CreateRegistry() =>
        new PacketRegistry<GameWorld>()
            .RegisterCorrelated<JoinRequest>(static (ref JoinRequest req, DunePeer<GameWorld> peer) =>
                peer.App.HandleJoin(ref req, peer))
            .Register<ActionIntentPacket>(static (ref ActionIntentPacket intent, DunePeer<GameWorld> peer) =>
                HandleActionIntent(ref intent, peer));

    public void OnPeerDisconnected(DunePeer<GameWorld> peer)
    {
        if (peer.UserState is not PlayerEntity player)
        {
            return;
        }

        peer.UserState = null;
        RemoveFromCell(player);
        _players.Remove(player.Id);

        int idx = player.ListIndex;
        int last = _playerList.Count - 1;
        if ((uint)idx <= (uint)last && ReferenceEquals(_playerList[idx], player))
        {
            if (idx != last)
            {
                PlayerEntity moved = _playerList[last];
                _playerList[idx] = moved;
                moved.ListIndex = idx;
            }

            _playerList.RemoveAt(last);
        }

        player.ListIndex = -1;
    }

    public bool TryGetPlayer(int playerId, out PlayerEntity? player) => _players.TryGetValue(playerId, out player);

    internal void PlacePlayerForTest(PlayerEntity player, float x, float y, bool clearSpawnProtection = true)
    {
        player.X = x;
        player.Y = y;
        if (clearSpawnProtection)
        {
            player.SpawnProtectUntil = 0.0;
        }

        UpdatePlayerCell(player);
    }

    public void Step(double deltaSeconds)
    {
        if (deltaSeconds <= 0.0)
        {
            return;
        }

        _simTime += deltaSeconds;
        _tickCount++;
        int playerCount = _playerList.Count;

        // 1. Validate & simulate requested intents (movement, reload, respawn, shooting).
        for (int i = 0; i < playerCount; i++)
        {
            PlayerEntity p = _playerList[i];
            SimulatePlayer(p, deltaSeconds);
        }

        // 2. Process validated gun shots (raycast walls + spatial grid players) and notify nearby observers.
        for (int i = 0; i < playerCount; i++)
        {
            PlayerEntity p = _playerList[i];
            if (p.PendingFire)
            {
                p.PendingFire = false;
                TryExecuteShot(p);
            }
        }

        // 3. Replicate compact per-object AOI directives to every joined player.
        ushort onlineCount = (ushort)Math.Min(ushort.MaxValue, playerCount);
        for (int i = 0; i < playerCount; i++)
        {
            ReplicateToPlayer(_playerList[i], onlineCount);
        }

        // 4. Snapshot last sent aim angles after all observers have read this tick's dirty flags.
        for (int i = 0; i < playerCount; i++)
        {
            _playerList[i].LastSentAimAngleQ = _playerList[i].AimAngleQ;
        }
    }

    private void HandleJoin(ref JoinRequest req, DunePeer<GameWorld> peer)
    {
        if (peer.UserState is PlayerEntity existing)
        {
            peer.Reply(in req, new JoinResponse
            {
                Accepted = true,
                PlayerId = existing.Id,
                MapSeed = Map.Seed,
                TilesPerSide = Map.TilesPerSide,
                TileSize = Map.TileSize,
                SpawnX = existing.X,
                SpawnY = existing.Y,
                AoiRadius = GameConstants.AoiRadius,
                MaxAmmo = GameConstants.MaxAmmo,
                MaxHp = GameConstants.MaxHp,
            });
            return;
        }

        string cleanName = SanitizeName(req.Name, _nextPlayerId);
        (float sx, float sy) = Map.FindOpenSpawnPoint(ref _rng);

        var player = new PlayerEntity(_nextPlayerId++, cleanName, peer, sx, sy)
        {
            SpawnProtectUntil = _simTime + GameConstants.SpawnProtectionSeconds,
            WasSpawnProtected = true,
        };

        peer.UserState = player;
        _players[player.Id] = player;
        player.ListIndex = _playerList.Count;
        _playerList.Add(player);
        AddToCell(player);

        peer.Reply(in req, new JoinResponse
        {
            Accepted = true,
            PlayerId = player.Id,
            MapSeed = Map.Seed,
            TilesPerSide = Map.TilesPerSide,
            TileSize = Map.TileSize,
            SpawnX = player.X,
            SpawnY = player.Y,
            AoiRadius = GameConstants.AoiRadius,
            MaxAmmo = GameConstants.MaxAmmo,
            MaxHp = GameConstants.MaxHp,
        });
    }

    private static void HandleActionIntent(ref ActionIntentPacket intent, DunePeer<GameWorld> peer)
    {
        if (peer.UserState is not PlayerEntity player)
        {
            return;
        }

        // Ignore Seq == 0, exact duplicates, and out-of-order / replayed old intent packets.
        if (intent.Seq == 0 ||
            (player.HasInputSeq && unchecked((int)(intent.Seq - player.LastInputSeq)) <= 0))
        {
            return;
        }

        // Never trust client ranges: clamp strictly to unit intent [-1, 1].
        player.HasInputSeq = true;
        player.LastInputSeq = intent.Seq;
        player.MoveX = Math.Clamp(intent.MoveX, (sbyte)-1, (sbyte)1);
        player.MoveY = Math.Clamp(intent.MoveY, (sbyte)-1, (sbyte)1);
        player.AimAngleQ = intent.AimAngleQ;

        if ((intent.Flags & ActionFlags.Fire) != 0)
        {
            player.PendingFire = true;
        }

        if ((intent.Flags & ActionFlags.Reload) != 0)
        {
            player.PendingReload = true;
        }
    }

    private void SimulatePlayer(PlayerEntity p, double dt)
    {
        p.MovedOrChangedThisTick = p.AimAngleQ != p.LastSentAimAngleQ;

        bool isSpawnProtected = _simTime < p.SpawnProtectUntil;
        if (p.WasSpawnProtected && !isSpawnProtected)
        {
            p.WasSpawnProtected = false;
            p.MovedOrChangedThisTick = true;
        }
        else
        {
            p.WasSpawnProtected = isSpawnProtected;
        }

        if (!p.Alive)
        {
            p.PendingReload = false;
            if (p.PendingFire)
            {
                p.PendingFire = false;
                TotalRejectedShots++;
            }

            if (_simTime >= p.RespawnAvailableAt)
            {
                RespawnPlayer(p);
            }

            return;
        }

        if (p.Reloading && _simTime >= p.ReloadCompleteAt)
        {
            p.Reloading = false;
            p.Ammo = GameConstants.MaxAmmo;
            p.MovedOrChangedThisTick = true;
        }

        if (p.PendingReload)
        {
            p.PendingReload = false;
            if (!p.Reloading && p.Ammo < GameConstants.MaxAmmo)
            {
                p.Reloading = true;
                p.ReloadCompleteAt = _simTime + GameConstants.ReloadDurationSeconds;
                p.MovedOrChangedThisTick = true;
            }
        }

        // Validate & compute movement strictly on the server with diagonal normalization and sliding walls.
        float mx = p.MoveX;
        float my = p.MoveY;
        p.IsMoving = mx != 0f || my != 0f;

        if (p.IsMoving)
        {
            float len = MathF.Sqrt((mx * mx) + (my * my));
            float speed = GameConstants.MoveSpeed * (float)dt;
            float dx = (mx / len) * speed;
            float dy = (my / len) * speed;

            (float nx, float ny) = Map.MoveWithSliding(p.X, p.Y, dx, dy, GameConstants.PlayerRadius);
            if (nx != p.X || ny != p.Y)
            {
                p.X = nx;
                p.Y = ny;
                p.MovedOrChangedThisTick = true;
                UpdatePlayerCell(p);
            }
        }
    }

    private void RespawnPlayer(PlayerEntity p)
    {
        (float sx, float sy) = Map.FindOpenSpawnPoint(ref _rng);
        p.X = sx;
        p.Y = sy;
        p.Hp = GameConstants.MaxHp;
        p.Ammo = GameConstants.MaxAmmo;
        p.Alive = true;
        p.Reloading = false;
        p.SpawnProtectUntil = _simTime + GameConstants.SpawnProtectionSeconds;
        p.WasSpawnProtected = true;
        p.MovedOrChangedThisTick = true;
        UpdatePlayerCell(p);
    }

    private void TryExecuteShot(PlayerEntity shooter)
    {
        // Strict server-side validation: must be alive, not reloading, have ammo, and respect fire cooldown.
        if (!shooter.Alive || shooter.Reloading || shooter.Ammo == 0 || _simTime < shooter.NextFireAt)
        {
            TotalRejectedShots++;
            return;
        }

        shooter.Ammo--;
        shooter.NextFireAt = _simTime + GameConstants.FireCooldownSeconds;
        shooter.SpawnProtectUntil = 0.0; // Shooting immediately drops spawn protection.
        shooter.WasSpawnProtected = false;
        shooter.MovedOrChangedThisTick = true;
        TotalValidShots++;

        if (shooter.Ammo == 0)
        {
            shooter.Reloading = true;
            shooter.ReloadCompleteAt = _simTime + GameConstants.ReloadDurationSeconds;
        }

        float angle = AngleCodec.Dequantize(shooter.AimAngleQ);
        float dirX = MathF.Cos(angle);
        float dirY = MathF.Sin(angle);
        float fromX = shooter.X + (dirX * GameConstants.MuzzleOffset);
        float fromY = shooter.Y + (dirY * GameConstants.MuzzleOffset);

        bool hitWall = Map.RaycastWall(shooter.X, shooter.Y, dirX, dirY, GameConstants.GunRange + GameConstants.MuzzleOffset, out float wallDistFromCenter);
        float maxRayDist = MathF.Max(0f, wallDistFromCenter - GameConstants.MuzzleOffset);
        HitKind hitKind = hitWall ? HitKind.Wall : HitKind.None;

        // Check only spatial cells overlapping the ray's bounding box.
        PlayerEntity? hitTarget = FindClosestRayHitPlayer(shooter, fromX, fromY, dirX, dirY, maxRayDist, out float targetDist);
        float finalDist = hitTarget is not null ? targetDist : maxRayDist;
        if (hitTarget is not null)
        {
            hitKind = HitKind.Player;
        }

        float toX = fromX + (dirX * finalDist);
        float toY = fromY + (dirY * finalDist);

        var shotPkt = new ShotFiredPacket
        {
            ShooterId = shooter.Id,
            FromX = fromX,
            FromY = fromY,
            ToX = toX,
            ToY = toY,
            HitKind = hitKind,
        };

        BroadcastToNearby(fromX, fromY, in shotPkt, mustNotifyA: shooter, mustNotifyB: hitTarget);

        if (hitTarget is not null)
        {
            TotalHits++;
            bool killed = false;
            if (hitTarget.Hp <= GameConstants.ShotDamage)
            {
                hitTarget.Hp = 0;
                hitTarget.Alive = false;
                hitTarget.Reloading = false;
                hitTarget.Deaths++;
                hitTarget.RespawnAvailableAt = _simTime + GameConstants.RespawnDelaySeconds;
                shooter.Kills++;
                killed = true;
                TotalKills++;
            }
            else
            {
                hitTarget.Hp -= GameConstants.ShotDamage;
            }

            hitTarget.MovedOrChangedThisTick = true;

            var dmgPkt = new ObjectDamagedPacket
            {
                ObjectId = hitTarget.Id,
                AttackerId = shooter.Id,
                NewHp = hitTarget.Hp,
                Killed = killed,
            };

            BroadcastToNearby(hitTarget.X, hitTarget.Y, in dmgPkt, mustNotifyA: shooter, mustNotifyB: hitTarget);
        }
    }

    private PlayerEntity? FindClosestRayHitPlayer(
        PlayerEntity shooter,
        float ox,
        float oy,
        float dirX,
        float dirY,
        float maxDist,
        out float closestDist)
    {
        float endX = ox + (dirX * maxDist);
        float endY = oy + (dirY * maxDist);
        float r = GameConstants.PlayerRadius;

        int minCx = Math.Clamp((int)MathF.Floor((MathF.Min(ox, endX) - r) / GameConstants.SpatialCellSize), 0, _gridSide - 1);
        int maxCx = Math.Clamp((int)MathF.Floor((MathF.Max(ox, endX) + r) / GameConstants.SpatialCellSize), 0, _gridSide - 1);
        int minCy = Math.Clamp((int)MathF.Floor((MathF.Min(oy, endY) - r) / GameConstants.SpatialCellSize), 0, _gridSide - 1);
        int maxCy = Math.Clamp((int)MathF.Floor((MathF.Max(oy, endY) + r) / GameConstants.SpatialCellSize), 0, _gridSide - 1);

        PlayerEntity? best = null;
        float bestDist = maxDist;
        float rSq = r * r;

        for (int cy = minCy; cy <= maxCy; cy++)
        {
            int rowOffset = cy * _gridSide;
            for (int cx = minCx; cx <= maxCx; cx++)
            {
                List<PlayerEntity> cell = _grid[rowOffset + cx];
                for (int i = 0; i < cell.Count; i++)
                {
                    PlayerEntity target = cell[i];
                    if (ReferenceEquals(target, shooter) || !target.Alive || _simTime < target.SpawnProtectUntil)
                    {
                        continue;
                    }

                    float toX = target.X - ox;
                    float toY = target.Y - oy;
                    float proj = (toX * dirX) + (toY * dirY);
                    if (proj < -r || proj > bestDist + r)
                    {
                        continue;
                    }

                    float perpSq = ((toX * toX) + (toY * toY)) - (proj * proj);
                    if (perpSq <= rSq)
                    {
                        float halfChord = MathF.Sqrt(MathF.Max(0f, rSq - perpSq));
                        float enter = proj - halfChord;
                        float exit = proj + halfChord;
                        if (exit >= 0f && enter <= bestDist)
                        {
                            float hitDist = MathF.Max(0f, enter);
                            if (hitDist < bestDist || (best is null && hitDist <= bestDist))
                            {
                                bestDist = hitDist;
                                best = target;
                            }
                        }
                    }
                }
            }
        }

        closestDist = bestDist;
        return best;
    }

    private void ReplicateToPlayer(PlayerEntity observer, ushort onlineCount)
    {
        CollectNearbyPlayers(observer.X, observer.Y, GameConstants.AoiRadius, observer, _nearbyScratch);

        bool fullRefresh = ((_tickCount + observer.Id) % GameConstants.FullRefreshIntervalTicks) == 0;
        _visibleIdScratch.Clear();
        _spawnScratch.Clear();
        int visibleLimit = Math.Min(_nearbyScratch.Count, GameConstants.MaxVisibleObjects);
        int batchCount = 0;

        for (int i = 0; i < visibleLimit; i++)
        {
            PlayerEntity other = _nearbyScratch[i];
            _visibleIdScratch.Add(other.Id);

            PlayerFlags otherFlags = BuildFlags(other);
            bool newlyVisible = observer.KnownObjects.Add(other.Id);
            if (newlyVisible || fullRefresh)
            {
                _spawnScratch.Add(new SpawnObjectPacket
                {
                    ObjectId = other.Id,
                    X = other.X,
                    Y = other.Y,
                    AimAngleQ = other.AimAngleQ,
                    Hp = other.Hp,
                    Flags = otherFlags,
                    Name = other.Name,
                });
            }
            else if (other.MovedOrChangedThisTick)
            {
                _moveBatchScratch[batchCount++] = new ObjectStateEntry(
                    other.Id,
                    other.X,
                    other.Y,
                    other.AimAngleQ,
                    other.Hp,
                    otherFlags);
            }
        }

        // Despawn objects that left AOI or disconnected.
        _despawnScratch.Clear();
        foreach (int knownId in observer.KnownObjects)
        {
            if (!_visibleIdScratch.Contains(knownId))
            {
                _despawnScratch.Add(knownId);
            }
        }

        for (int i = 0; i < _despawnScratch.Count; i++)
        {
            observer.KnownObjects.Remove(_despawnScratch[i]);
        }

        var selfStatus = new SelfStatusPacket
        {
            LastInputSeq = observer.LastInputSeq,
            ObjectId = observer.Id,
            X = observer.X,
            Y = observer.Y,
            AimAngleQ = observer.AimAngleQ,
            Hp = observer.Hp,
            Ammo = observer.Ammo,
            Flags = BuildFlags(observer),
            Kills = (ushort)Math.Min(ushort.MaxValue, observer.Kills),
            Deaths = (ushort)Math.Min(ushort.MaxValue, observer.Deaths),
            OnlinePlayers = onlineCount,
            VisibleCount = (ushort)visibleLimit,
        };

        var cursor = new ReplicationCursor(this, batchCount, selfStatus);
        while (!cursor.IsComplete)
        {
            int before = cursor.TotalSent;
            UdpSendStatus status = observer.Peer.SendBatch(
                MaxReplicationBatchBytes,
                ref cursor,
                static (ref PacketBatchWriter batch, ref ReplicationCursor c) =>
                {
                    while (c.SpawnIndex < c.World._spawnScratch.Count)
                    {
                        SpawnObjectPacket spawn = c.World._spawnScratch[c.SpawnIndex];
                        if (!batch.TryAdd(in spawn))
                        {
                            break;
                        }

                        c.SpawnIndex++;
                    }

                    bool spawnsDone = c.SpawnIndex >= c.World._spawnScratch.Count;
                    if (spawnsDone && c.MoveBatchCount > 0 && !c.MoveBatchSent)
                    {
                        var moveBatch = new BatchMoveObjectsPacket
                        {
                            Entries = c.World._moveBatchScratch,
                            Count = c.MoveBatchCount,
                        };
                        if (batch.TryAdd(in moveBatch))
                        {
                            c.MoveBatchSent = true;
                        }
                    }

                    bool movesDone = c.MoveBatchCount == 0 || c.MoveBatchSent;
                    if (spawnsDone && movesDone)
                    {
                        while (c.DespawnIndex < c.World._despawnScratch.Count)
                        {
                            int deadOrFarId = c.World._despawnScratch[c.DespawnIndex];
                            var despawn = new DespawnObjectPacket
                            {
                                ObjectId = deadOrFarId,
                                Reason = c.World._players.ContainsKey(deadOrFarId) ? DespawnReason.LeftAoi : DespawnReason.Disconnected,
                            };
                            if (!batch.TryAdd(in despawn))
                            {
                                break;
                            }

                            c.DespawnIndex++;
                        }
                    }

                    if (spawnsDone && movesDone && c.DespawnIndex >= c.World._despawnScratch.Count && !c.SelfStatusSent)
                    {
                        if (batch.TryAdd(in c.SelfStatus))
                        {
                            c.SelfStatusSent = true;
                        }
                    }

                    return batch.Count > 0;
                });

            if (status != UdpSendStatus.Sent || cursor.TotalSent == before)
            {
                break;
            }
        }
    }

    private struct ReplicationCursor(GameWorld world, int moveBatchCount, SelfStatusPacket selfStatus)
    {
        public readonly GameWorld World = world;
        public readonly int MoveBatchCount = moveBatchCount;
        public SelfStatusPacket SelfStatus = selfStatus;
        public int SpawnIndex;
        public bool MoveBatchSent;
        public int DespawnIndex;
        public bool SelfStatusSent;

        public readonly int TotalSent =>
            SpawnIndex + (MoveBatchSent ? 1 : 0) + DespawnIndex + (SelfStatusSent ? 1 : 0);

        public readonly bool IsComplete =>
            SpawnIndex >= World._spawnScratch.Count &&
            (MoveBatchCount == 0 || MoveBatchSent) &&
            DespawnIndex >= World._despawnScratch.Count &&
            SelfStatusSent;
    }

    private void BroadcastToNearby<TPacket>(
        float x,
        float y,
        in TPacket packet,
        PlayerEntity? mustNotifyA = null,
        PlayerEntity? mustNotifyB = null)
        where TPacket : IPacketData<TPacket>
    {
        float r = GameConstants.AoiRadius;
        float rSq = r * r;
        int minCx = Math.Clamp((int)MathF.Floor((x - r) / GameConstants.SpatialCellSize), 0, _gridSide - 1);
        int maxCx = Math.Clamp((int)MathF.Floor((x + r) / GameConstants.SpatialCellSize), 0, _gridSide - 1);
        int minCy = Math.Clamp((int)MathF.Floor((y - r) / GameConstants.SpatialCellSize), 0, _gridSide - 1);
        int maxCy = Math.Clamp((int)MathF.Floor((y + r) / GameConstants.SpatialCellSize), 0, _gridSide - 1);

        bool notifiedA = mustNotifyA is null;
        bool notifiedB = mustNotifyB is null || ReferenceEquals(mustNotifyA, mustNotifyB);
        int sent = 0;
        for (int cy = minCy; cy <= maxCy; cy++)
        {
            int rowOffset = cy * _gridSide;
            for (int cx = minCx; cx <= maxCx; cx++)
            {
                List<PlayerEntity> cell = _grid[rowOffset + cx];
                for (int i = 0; i < cell.Count; i++)
                {
                    PlayerEntity viewer = cell[i];
                    float dx = viewer.X - x;
                    float dy = viewer.Y - y;
                    if ((dx * dx) + (dy * dy) <= rSq)
                    {
                        viewer.Peer.Send(in packet);
                        if (ReferenceEquals(viewer, mustNotifyA))
                        {
                            notifiedA = true;
                        }
                        else if (ReferenceEquals(viewer, mustNotifyB))
                        {
                            notifiedB = true;
                        }

                        if (++sent >= GameConstants.MaxVisibleObjects + 1)
                        {
                            goto EnsureDirect;
                        }
                    }
                }
            }
        }

    EnsureDirect:
        if (!notifiedA)
        {
            mustNotifyA!.Peer.Send(in packet);
        }

        if (!notifiedB)
        {
            mustNotifyB!.Peer.Send(in packet);
        }
    }

    private void CollectNearbyPlayers(float x, float y, float radius, PlayerEntity exclude, List<PlayerEntity> output)
    {
        output.Clear();
        float rSq = radius * radius;

        int minCx = Math.Clamp((int)MathF.Floor((x - radius) / GameConstants.SpatialCellSize), 0, _gridSide - 1);
        int maxCx = Math.Clamp((int)MathF.Floor((x + radius) / GameConstants.SpatialCellSize), 0, _gridSide - 1);
        int minCy = Math.Clamp((int)MathF.Floor((y - radius) / GameConstants.SpatialCellSize), 0, _gridSide - 1);
        int maxCy = Math.Clamp((int)MathF.Floor((y + radius) / GameConstants.SpatialCellSize), 0, _gridSide - 1);

        for (int cy = minCy; cy <= maxCy; cy++)
        {
            int rowOffset = cy * _gridSide;
            for (int cx = minCx; cx <= maxCx; cx++)
            {
                List<PlayerEntity> cell = _grid[rowOffset + cx];
                for (int i = 0; i < cell.Count; i++)
                {
                    PlayerEntity p = cell[i];
                    if (ReferenceEquals(p, exclude))
                    {
                        continue;
                    }

                    float dx = p.X - x;
                    float dy = p.Y - y;
                    if ((dx * dx) + (dy * dy) <= rSq)
                    {
                        output.Add(p);
                        if (output.Count >= GameConstants.MaxVisibleObjects)
                        {
                            return;
                        }
                    }
                }
            }
        }
    }

    private PlayerFlags BuildFlags(PlayerEntity p)
    {
        PlayerFlags flags = PlayerFlags.None;
        if (p.Alive)
        {
            flags |= PlayerFlags.Alive;
        }

        if (p.Reloading)
        {
            flags |= PlayerFlags.Reloading;
        }

        if (p.IsMoving)
        {
            flags |= PlayerFlags.Moving;
        }

        if (_simTime < p.SpawnProtectUntil)
        {
            flags |= PlayerFlags.SpawnProtected;
        }

        return flags;
    }

    private int GetCellCoord(float value) =>
        Math.Clamp((int)MathF.Floor(value / GameConstants.SpatialCellSize), 0, _gridSide - 1);

    private void AddToCell(PlayerEntity p)
    {
        p.CellX = GetCellCoord(p.X);
        p.CellY = GetCellCoord(p.Y);
        _grid[(p.CellY * _gridSide) + p.CellX].Add(p);
    }

    private void RemoveFromCell(PlayerEntity p)
    {
        List<PlayerEntity> cell = _grid[(p.CellY * _gridSide) + p.CellX];
        int idx = cell.IndexOf(p);
        if (idx >= 0)
        {
            int last = cell.Count - 1;
            cell[idx] = cell[last];
            cell.RemoveAt(last);
        }
    }

    private void UpdatePlayerCell(PlayerEntity p)
    {
        int newCx = GetCellCoord(p.X);
        int newCy = GetCellCoord(p.Y);
        if (newCx == p.CellX && newCy == p.CellY)
        {
            return;
        }

        RemoveFromCell(p);
        p.CellX = newCx;
        p.CellY = newCy;
        _grid[(newCy * _gridSide) + newCx].Add(p);
    }

    private static string SanitizeName(string? name, int id)
    {
        if (string.IsNullOrWhiteSpace(name))
        {
            return $"P{id}";
        }

        Span<char> buf = stackalloc char[16];
        int len = 0;
        ReadOnlySpan<char> trimmed = name.AsSpan().Trim();
        int i = 0;
        while (i < trimmed.Length && len < buf.Length)
        {
            char c = trimmed[i];
            if (char.IsHighSurrogate(c))
            {
                if (i + 1 < trimmed.Length && char.IsLowSurrogate(trimmed[i + 1]))
                {
                    if (len + 2 > buf.Length)
                    {
                        break;
                    }

                    buf[len++] = c;
                    buf[len++] = trimmed[i + 1];
                    i += 2;
                    continue;
                }

                i++;
                continue;
            }

            if (char.IsLowSurrogate(c))
            {
                i++;
                continue;
            }

            UnicodeCategory cat = CharUnicodeInfo.GetUnicodeCategory(c);
            if (cat is not (UnicodeCategory.Control or UnicodeCategory.Format or UnicodeCategory.Surrogate))
            {
                buf[len++] = c;
            }

            i++;
        }

        return len == 0 ? $"P{id}" : new string(buf[..len]);
    }

    public sealed class PlayerEntity
    {
        internal PlayerEntity(int id, string name, DunePeer<GameWorld> peer, float x, float y)
        {
            Id = id;
            Name = name;
            Peer = peer;
            X = x;
            Y = y;
            Hp = GameConstants.MaxHp;
            Ammo = GameConstants.MaxAmmo;
            Alive = true;
            MovedOrChangedThisTick = true;
        }

        public int Id { get; }
        public string Name { get; }
        public DunePeer<GameWorld> Peer { get; }
        public float X { get; internal set; }
        public float Y { get; internal set; }
        public short AimAngleQ { get; internal set; }
        public short LastSentAimAngleQ { get; internal set; }
        public sbyte MoveX { get; internal set; }
        public sbyte MoveY { get; internal set; }
        public uint LastInputSeq { get; internal set; }
        public bool HasInputSeq { get; internal set; }
        public byte Hp { get; internal set; }
        public byte Ammo { get; internal set; }
        public int Kills { get; internal set; }
        public int Deaths { get; internal set; }
        public bool Alive { get; internal set; }
        public bool Reloading { get; internal set; }
        public bool IsMoving { get; internal set; }
        public bool PendingFire { get; internal set; }
        public bool PendingReload { get; internal set; }
        public bool MovedOrChangedThisTick { get; internal set; }
        public bool WasSpawnProtected { get; internal set; }
        public double NextFireAt { get; internal set; }
        public double ReloadCompleteAt { get; internal set; }
        public double RespawnAvailableAt { get; internal set; }
        public double SpawnProtectUntil { get; internal set; }
        internal int CellX { get; set; }
        internal int CellY { get; set; }
        internal int ListIndex { get; set; } = -1;
        internal HashSet<int> KnownObjects { get; } = [];
    }
}
