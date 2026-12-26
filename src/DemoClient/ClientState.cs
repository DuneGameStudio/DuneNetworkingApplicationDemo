using DemoShared;
using DuneNetworkingInfrastructure.Packets;
using DuneNetworkingInfrastructure.Peers;

namespace DemoClient;

/// <summary>
/// Dumb client-side mirror updated exclusively by authoritative directives from DemoServer.
/// </summary>
public sealed class ClientState
{
    private const double ReloadRetryDurationSeconds = 0.50;

    private readonly Dictionary<int, RemoteObject> _objects = [];
    private readonly Queue<TracerVisual> _tracers = [];
    private readonly Dictionary<int, double> _hitFlashes = [];
    private readonly List<int> _expiredScratch = [];
    private readonly Lock _inputLock = new();
    private readonly Lock _stateLock = new();

    private sbyte _inputMoveX;
    private sbyte _inputMoveY;
    private short _inputAimAngleQ;
    private ActionFlags _pendingActions;
    private bool _reloadRetryActive;
    private double _reloadRetryUntil;
    private uint _inputSeq;
    private double _clockSeconds;
    private InitConfig? _initConfig;

    public bool Joined { get; private set; }
    public int MyPlayerId { get; private set; }
    public WorldMap? Map => CurrentInitConfig?.Map;
    public float AoiRadius => CurrentInitConfig?.AoiRadius ?? 0f;
    public byte MaxHp => CurrentInitConfig?.MaxHp ?? GameConstants.MaxHp;
    public byte MaxAmmo => CurrentInitConfig?.MaxAmmo ?? GameConstants.MaxAmmo;

    public InitConfig? CurrentInitConfig
    {
        get
        {
            using (_stateLock.EnterScope())
            {
                return _initConfig;
            }
        }
    }

    public float MyX { get; private set; }
    public float MyY { get; private set; }
    public short MyAimAngleQ { get; private set; }
    public byte MyHp { get; private set; }
    public byte MyAmmo { get; private set; }
    public PlayerFlags MyFlags { get; private set; }
    public ushort MyKills { get; private set; }
    public ushort MyDeaths { get; private set; }
    public ushort OnlinePlayers { get; private set; }
    public ushort VisibleCount { get; private set; }
    public uint LastAckedSeq { get; private set; }

    public IReadOnlyDictionary<int, RemoteObject> Objects => _objects;

    public static PacketRegistry<ClientState> CreateRegistry() =>
        new PacketRegistry<ClientState>()
            .RegisterResponse<JoinResponse>()
            .Register<SelfStatusPacket>(static (ref SelfStatusPacket pkt, DunePeer<ClientState> peer) =>
                peer.App.ApplySelfStatus(in pkt))
            .Register<SpawnObjectPacket>(static (ref SpawnObjectPacket pkt, DunePeer<ClientState> peer) =>
                peer.App.ApplySpawn(in pkt))
            .Register<BatchMoveObjectsPacket>(static (ref BatchMoveObjectsPacket pkt, DunePeer<ClientState> peer) =>
                peer.App.ApplyBatchMove(in pkt))
            .Register<ShotFiredPacket>(static (ref ShotFiredPacket pkt, DunePeer<ClientState> peer) =>
                peer.App.ApplyShot(in pkt))
            .Register<ObjectDamagedPacket>(static (ref ObjectDamagedPacket pkt, DunePeer<ClientState> peer) =>
                peer.App.ApplyDamaged(in pkt))
            .Register<DespawnObjectPacket>(static (ref DespawnObjectPacket pkt, DunePeer<ClientState> peer) =>
                peer.App.ApplyDespawn(in pkt));

    public bool ApplyJoin(in JoinResponse resp)
    {
        WorldMap? map = null;
        if (resp.Accepted)
        {
            if (resp.TilesPerSide is < 16 or > 1024 ||
                (resp.TilesPerSide % 16) != 0 ||
                resp.TileSize < 8 ||
                (long)resp.TilesPerSide * resp.TileSize > int.MaxValue)
            {
                ResetSessionLocked(initConfig: null, accepted: false, playerId: 0, spawnX: 0f, spawnY: 0f, maxHp: GameConstants.MaxHp, maxAmmo: GameConstants.MaxAmmo);
                return false;
            }

            map = new WorldMap(resp.MapSeed, resp.TilesPerSide, resp.TileSize);
        }

        using (_stateLock.EnterScope())
        {
            InitConfig? cfg = resp.Accepted && map is not null
                ? new InitConfig(
                    map,
                    float.IsFinite(resp.AoiRadius) && resp.AoiRadius >= 0f ? resp.AoiRadius : GameConstants.AoiRadius,
                    resp.MaxHp > 0 ? resp.MaxHp : GameConstants.MaxHp,
                    resp.MaxAmmo > 0 ? resp.MaxAmmo : GameConstants.MaxAmmo)
                : null;

            ResetSessionLocked(
                cfg,
                resp.Accepted,
                resp.PlayerId,
                float.IsFinite(resp.SpawnX) ? resp.SpawnX : 0f,
                float.IsFinite(resp.SpawnY) ? resp.SpawnY : 0f,
                cfg?.MaxHp ?? GameConstants.MaxHp,
                cfg?.MaxAmmo ?? GameConstants.MaxAmmo);
        }

        using (_inputLock.EnterScope())
        {
            _pendingActions = ActionFlags.None;
            _reloadRetryActive = false;
            _reloadRetryUntil = 0.0;
        }

        return resp.Accepted;
    }

    private void ResetSessionLocked(
        InitConfig? initConfig,
        bool accepted,
        int playerId,
        float spawnX,
        float spawnY,
        byte maxHp,
        byte maxAmmo)
    {
        _initConfig = initConfig;
        Joined = accepted;
        MyPlayerId = accepted ? playerId : 0;
        MyX = accepted ? spawnX : 0f;
        MyY = accepted ? spawnY : 0f;
        MyAimAngleQ = 0;
        MyHp = accepted ? maxHp : (byte)0;
        MyAmmo = accepted ? maxAmmo : (byte)0;
        MyFlags = accepted ? PlayerFlags.Alive : PlayerFlags.None;
        MyKills = 0;
        MyDeaths = 0;
        OnlinePlayers = 0;
        VisibleCount = 0;
        LastAckedSeq = 0;
        _objects.Clear();
        _tracers.Clear();
        _hitFlashes.Clear();
    }

    public void SetBrowserInput(sbyte moveX, sbyte moveY, float aimRadians, bool fire, bool reload)
    {
        using (_inputLock.EnterScope())
        {
            _inputMoveX = Math.Clamp(moveX, (sbyte)-1, (sbyte)1);
            _inputMoveY = Math.Clamp(moveY, (sbyte)-1, (sbyte)1);
            _inputAimAngleQ = AngleCodec.Quantize(aimRadians);
            if (fire)
            {
                _pendingActions |= ActionFlags.Fire;
            }

            if (reload && (MyFlags & PlayerFlags.Reloading) == 0 && MyAmmo < MaxAmmo)
            {
                _reloadRetryActive = true;
                _reloadRetryUntil = Volatile.Read(ref _clockSeconds) + ReloadRetryDurationSeconds;
            }
        }
    }

    public ActionIntentPacket ConsumeNextIntent()
    {
        using (_inputLock.EnterScope())
        {
            ActionFlags flags = _pendingActions;
            if (_reloadRetryActive)
            {
                if ((MyFlags & PlayerFlags.Reloading) != 0 ||
                    MyAmmo >= MaxAmmo ||
                    Volatile.Read(ref _clockSeconds) >= _reloadRetryUntil)
                {
                    _reloadRetryActive = false;
                }
                else
                {
                    flags |= ActionFlags.Reload;
                }
            }

            var intent = new ActionIntentPacket
            {
                Seq = ++_inputSeq,
                MoveX = _inputMoveX,
                MoveY = _inputMoveY,
                AimAngleQ = _inputAimAngleQ,
                Flags = flags,
            };
            _pendingActions = ActionFlags.None;
            return intent;
        }
    }

    public void AdvanceClock(double dt)
    {
        double now = _clockSeconds + dt;
        Volatile.Write(ref _clockSeconds, now);

        while (_tracers.Count > 0 && now - _tracers.Peek().CreatedAt > 0.14)
        {
            _tracers.Dequeue();
        }

        _expiredScratch.Clear();
        foreach (KeyValuePair<int, RemoteObject> kvp in _objects)
        {
            if (now - kvp.Value.LastSeenAt > GameConstants.RemoteObjectExpirySeconds)
            {
                _expiredScratch.Add(kvp.Key);
            }
        }

        for (int i = 0; i < _expiredScratch.Count; i++)
        {
            int id = _expiredScratch[i];
            _objects.Remove(id);
            _hitFlashes.Remove(id);
        }

        if (_hitFlashes.Count > 0)
        {
            _expiredScratch.Clear();
            foreach (KeyValuePair<int, double> kvp in _hitFlashes)
            {
                if (now >= kvp.Value)
                {
                    _expiredScratch.Add(kvp.Key);
                }
            }

            for (int i = 0; i < _expiredScratch.Count; i++)
            {
                _hitFlashes.Remove(_expiredScratch[i]);
            }
        }
    }

    public IEnumerable<TracerVisual> ActiveTracers => _tracers;

    public bool IsFlashing(int objectId) =>
        _hitFlashes.TryGetValue(objectId, out double until) && _clockSeconds < until;

    private void ApplySelfStatus(in SelfStatusPacket pkt)
    {
        LastAckedSeq = pkt.LastInputSeq;
        MyPlayerId = pkt.ObjectId;
        MyX = float.IsFinite(pkt.X) ? pkt.X : 0f;
        MyY = float.IsFinite(pkt.Y) ? pkt.Y : 0f;
        MyAimAngleQ = pkt.AimAngleQ;
        MyHp = pkt.Hp;
        MyAmmo = pkt.Ammo;
        MyFlags = pkt.Flags;
        MyKills = pkt.Kills;
        MyDeaths = pkt.Deaths;
        OnlinePlayers = pkt.OnlinePlayers;
        VisibleCount = pkt.VisibleCount;
    }

    private void ApplySpawn(in SpawnObjectPacket pkt)
    {
        _objects[pkt.ObjectId] = new RemoteObject
        {
            Id = pkt.ObjectId,
            X = float.IsFinite(pkt.X) ? pkt.X : 0f,
            Y = float.IsFinite(pkt.Y) ? pkt.Y : 0f,
            AimAngleQ = pkt.AimAngleQ,
            Hp = pkt.Hp,
            Flags = pkt.Flags,
            Name = pkt.Name ?? $"P{pkt.ObjectId}",
            LastSeenAt = _clockSeconds,
        };
    }

    private void ApplyBatchMove(in BatchMoveObjectsPacket pkt)
    {
        if (pkt.Entries is null)
        {
            return;
        }

        double now = _clockSeconds;
        for (int i = 0; i < pkt.Count; i++)
        {
            ObjectStateEntry e = pkt.Entries[i];
            float x = float.IsFinite(e.X) ? e.X : 0f;
            float y = float.IsFinite(e.Y) ? e.Y : 0f;
            if (_objects.TryGetValue(e.ObjectId, out RemoteObject? obj))
            {
                obj.X = x;
                obj.Y = y;
                obj.AimAngleQ = e.AimAngleQ;
                obj.Hp = e.Hp;
                obj.Flags = e.Flags;
                obj.LastSeenAt = now;
            }
            else
            {
                _objects[e.ObjectId] = new RemoteObject
                {
                    Id = e.ObjectId,
                    X = x,
                    Y = y,
                    AimAngleQ = e.AimAngleQ,
                    Hp = e.Hp,
                    Flags = e.Flags,
                    Name = $"P{e.ObjectId}",
                    LastSeenAt = now,
                };
            }
        }
    }

    private void ApplyShot(in ShotFiredPacket pkt)
    {
        if (_tracers.Count > 128)
        {
            _tracers.Dequeue();
        }

        _tracers.Enqueue(new TracerVisual(pkt.FromX, pkt.FromY, pkt.ToX, pkt.ToY, pkt.HitKind, _clockSeconds));
    }

    private void ApplyDamaged(in ObjectDamagedPacket pkt)
    {
        _hitFlashes[pkt.ObjectId] = _clockSeconds + 0.16;
        if (pkt.ObjectId == MyPlayerId)
        {
            MyHp = pkt.NewHp;
        }
        else if (_objects.TryGetValue(pkt.ObjectId, out RemoteObject? obj))
        {
            obj.Hp = pkt.NewHp;
            obj.LastSeenAt = _clockSeconds;
            if (pkt.Killed)
            {
                obj.Flags &= ~PlayerFlags.Alive;
            }
        }
    }

    private void ApplyDespawn(in DespawnObjectPacket pkt)
    {
        _objects.Remove(pkt.ObjectId);
        _hitFlashes.Remove(pkt.ObjectId);
    }

    public sealed record InitConfig(
        WorldMap Map,
        float AoiRadius,
        byte MaxHp,
        byte MaxAmmo);

    public sealed class RemoteObject
    {
        public int Id { get; init; }
        public float X { get; set; }
        public float Y { get; set; }
        public short AimAngleQ { get; set; }
        public byte Hp { get; set; }
        public PlayerFlags Flags { get; set; }
        public string Name { get; set; } = string.Empty;
        public double LastSeenAt { get; set; }
    }

    public readonly record struct TracerVisual(
        float FromX,
        float FromY,
        float ToX,
        float ToY,
        HitKind HitKind,
        double CreatedAt);
}
