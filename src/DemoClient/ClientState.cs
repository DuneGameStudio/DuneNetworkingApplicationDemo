using DemoShared;
using DuneNetworkingInfrastructure.Packets;
using DuneNetworkingInfrastructure.Peers;

namespace DemoClient;

/// <summary>
/// Dumb client-side mirror updated exclusively by authoritative directives from DemoServer.
/// </summary>
public sealed class ClientState
{
    private readonly Dictionary<int, RemoteObject> _objects = [];
    private readonly Queue<TracerVisual> _tracers = [];
    private readonly Dictionary<int, double> _hitFlashes = [];
    private readonly Lock _inputLock = new();

    private sbyte _inputMoveX;
    private sbyte _inputMoveY;
    private short _inputAimAngleQ;
    private ActionFlags _pendingActions;
    private uint _inputSeq;
    private double _clockSeconds;

    public bool Joined { get; private set; }
    public int MyPlayerId { get; private set; }
    public WorldMap? Map { get; private set; }
    public float AoiRadius { get; private set; }
    public byte MaxHp { get; private set; } = GameConstants.MaxHp;
    public byte MaxAmmo { get; private set; } = GameConstants.MaxAmmo;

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

    public void ApplyJoin(in JoinResponse resp)
    {
        Joined = resp.Accepted;
        MyPlayerId = resp.PlayerId;
        Map = new WorldMap(resp.MapSeed, resp.TilesPerSide, resp.TileSize);
        AoiRadius = resp.AoiRadius;
        MaxAmmo = resp.MaxAmmo;
        MaxHp = resp.MaxHp;
        MyX = resp.SpawnX;
        MyY = resp.SpawnY;
        MyHp = resp.MaxHp;
        MyAmmo = resp.MaxAmmo;
        MyFlags = PlayerFlags.Alive;
        _objects.Clear();
        _tracers.Clear();
        _hitFlashes.Clear();
    }

    public void SetBrowserInput(sbyte moveX, sbyte moveY, float aimRadians, bool fire, bool reload, bool respawn)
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

            if (reload)
            {
                _pendingActions |= ActionFlags.Reload;
            }

            if (respawn)
            {
                _pendingActions |= ActionFlags.Respawn;
            }
        }
    }

    public ActionIntentPacket ConsumeNextIntent()
    {
        using (_inputLock.EnterScope())
        {
            var intent = new ActionIntentPacket
            {
                Seq = ++_inputSeq,
                MoveX = _inputMoveX,
                MoveY = _inputMoveY,
                AimAngleQ = _inputAimAngleQ,
                Flags = _pendingActions,
            };
            _pendingActions = ActionFlags.None;
            return intent;
        }
    }

    public void AdvanceClock(double dt)
    {
        _clockSeconds += dt;
        while (_tracers.Count > 0 && _clockSeconds - _tracers.Peek().CreatedAt > 0.14)
        {
            _tracers.Dequeue();
        }
    }

    public IEnumerable<TracerVisual> ActiveTracers => _tracers;

    public bool IsFlashing(int objectId) =>
        _hitFlashes.TryGetValue(objectId, out double until) && _clockSeconds < until;

    private void ApplySelfStatus(in SelfStatusPacket pkt)
    {
        LastAckedSeq = pkt.LastInputSeq;
        MyPlayerId = pkt.ObjectId;
        MyX = pkt.X;
        MyY = pkt.Y;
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
            X = pkt.X,
            Y = pkt.Y,
            AimAngleQ = pkt.AimAngleQ,
            Hp = pkt.Hp,
            Flags = pkt.Flags,
            Name = pkt.Name ?? $"P{pkt.ObjectId}",
        };
    }

    private void ApplyBatchMove(in BatchMoveObjectsPacket pkt)
    {
        if (pkt.Entries is null)
        {
            return;
        }

        for (int i = 0; i < pkt.Count; i++)
        {
            ObjectStateEntry e = pkt.Entries[i];
            if (_objects.TryGetValue(e.ObjectId, out RemoteObject? obj))
            {
                obj.X = e.X;
                obj.Y = e.Y;
                obj.AimAngleQ = e.AimAngleQ;
                obj.Hp = e.Hp;
                obj.Flags = e.Flags;
            }
            else
            {
                _objects[e.ObjectId] = new RemoteObject
                {
                    Id = e.ObjectId,
                    X = e.X,
                    Y = e.Y,
                    AimAngleQ = e.AimAngleQ,
                    Hp = e.Hp,
                    Flags = e.Flags,
                    Name = $"P{e.ObjectId}",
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

    public sealed class RemoteObject
    {
        public int Id { get; init; }
        public float X { get; set; }
        public float Y { get; set; }
        public short AimAngleQ { get; set; }
        public byte Hp { get; set; }
        public PlayerFlags Flags { get; set; }
        public string Name { get; set; } = string.Empty;
    }

    public readonly record struct TracerVisual(
        float FromX,
        float FromY,
        float ToX,
        float ToY,
        HitKind HitKind,
        double CreatedAt);
}
