using DuneNetworkingInfrastructure.Correlation;
using DuneNetworkingInfrastructure.Packets;

namespace DemoShared;

/// <summary>Intent flags sent from client to server inside <see cref="ActionIntentPacket"/>.</summary>
[Flags]
public enum ActionFlags : byte
{
    None = 0,
    Fire = 1 << 0,
    Reload = 1 << 1,
}

/// <summary>Authoritative state flags broadcast by the server for each player object.</summary>
[Flags]
public enum PlayerFlags : byte
{
    None = 0,
    Alive = 1 << 0,
    Reloading = 1 << 1,
    Moving = 1 << 2,
    SpawnProtected = 1 << 3,
}

/// <summary>Reason why an object is despawned from a client's view.</summary>
public enum DespawnReason : byte
{
    LeftAoi = 0,
    Disconnected = 1,
}

/// <summary>What a validated server raycast hit.</summary>
public enum HitKind : byte
{
    None = 0,
    Wall = 1,
    Player = 2,
}

/// <summary>Quantizes angles cleanly between radians [-PI, PI] and signed 16-bit integers.</summary>
public static class AngleCodec
{
    private const float ToShortScale = 32767f / MathF.PI;
    private const float ToRadiansScale = MathF.PI / 32767f;

    public static short Quantize(float radians)
    {
        if (!float.IsFinite(radians))
        {
            return 0;
        }

        float wrapped = MathF.Atan2(MathF.Sin(radians), MathF.Cos(radians));
        return (short)Math.Clamp((int)MathF.Round(wrapped * ToShortScale), -32767, 32767);
    }

    public static float Dequantize(short quantized) => quantized * ToRadiansScale;
}

/// <summary>Client -&gt; Server correlated request to enter the massive 2D map.</summary>
public struct JoinRequest : ICorrelatedPacketData<JoinRequest>
{
    public static ushort PacketId => 0x0001;
    public int CorrelationId { get; set; }
    public string? Name;

    public int GetMaxByteCount() => PacketWriter.GetMaxStringByteCount(Name);

    public bool TryWrite(ref PacketWriter writer) => writer.TryWriteString(Name);

    public static bool TryRead(ref PacketReader reader, out JoinRequest packet)
    {
        packet = default;
        return reader.TryReadString(out packet.Name);
    }
}

/// <summary>Server -&gt; Client join confirmation providing deterministic map seed and spawn coordinates.</summary>
public struct JoinResponse : ICorrelatedPacketData<JoinResponse>
{
    public static ushort PacketId => 0x0002;
    public int CorrelationId { get; set; }
    public bool Accepted;
    public int PlayerId;
    public int MapSeed;
    public int TilesPerSide;
    public int TileSize;
    public float SpawnX;
    public float SpawnY;
    public float AoiRadius;
    public byte MaxAmmo;
    public byte MaxHp;

    public int GetMaxByteCount() => 1 + (4 * 6) + 4 + 1 + 1;

    public bool TryWrite(ref PacketWriter writer) =>
        writer.TryWriteBool(Accepted) &&
        writer.TryWriteInt32(PlayerId) &&
        writer.TryWriteInt32(MapSeed) &&
        writer.TryWriteInt32(TilesPerSide) &&
        writer.TryWriteInt32(TileSize) &&
        writer.TryWriteSingle(SpawnX) &&
        writer.TryWriteSingle(SpawnY) &&
        writer.TryWriteSingle(AoiRadius) &&
        writer.TryWriteByte(MaxAmmo) &&
        writer.TryWriteByte(MaxHp);

    public static bool TryRead(ref PacketReader reader, out JoinResponse packet)
    {
        packet = default;
        return reader.TryReadBool(out packet.Accepted) &&
               reader.TryReadInt32(out packet.PlayerId) &&
               reader.TryReadInt32(out packet.MapSeed) &&
               reader.TryReadInt32(out packet.TilesPerSide) &&
               reader.TryReadInt32(out packet.TileSize) &&
               reader.TryReadSingle(out packet.SpawnX) &&
               reader.TryReadSingle(out packet.SpawnY) &&
               reader.TryReadSingle(out packet.AoiRadius) &&
               reader.TryReadByte(out packet.MaxAmmo) &&
               reader.TryReadByte(out packet.MaxHp);
    }
}

/// <summary>
/// Client -&gt; Server intent request (9 bytes payload).
/// The client NEVER reports positions, hits, ammo, or health — only requested inputs.
/// </summary>
public struct ActionIntentPacket : IPacketData<ActionIntentPacket>
{
    public static ushort PacketId => 0x0010;
    public uint Seq;
    public sbyte MoveX;
    public sbyte MoveY;
    public short AimAngleQ;
    public ActionFlags Flags;

    public int GetMaxByteCount() => 4 + 1 + 1 + 2 + 1;

    public bool TryWrite(ref PacketWriter writer) =>
        writer.TryWriteUInt32(Seq) &&
        writer.TryWriteByte((byte)MoveX) &&
        writer.TryWriteByte((byte)MoveY) &&
        writer.TryWriteInt16(AimAngleQ) &&
        writer.TryWriteByte((byte)Flags);

    public static bool TryRead(ref PacketReader reader, out ActionIntentPacket packet)
    {
        packet = default;
        if (!reader.TryReadUInt32(out packet.Seq) ||
            !reader.TryReadByte(out byte mx) ||
            !reader.TryReadByte(out byte my) ||
            !reader.TryReadInt16(out packet.AimAngleQ) ||
            !reader.TryReadByte(out byte flags))
        {
            return false;
        }

        packet.MoveX = (sbyte)mx;
        packet.MoveY = (sbyte)my;
        packet.Flags = (ActionFlags)flags;
        return true;
    }
}

/// <summary>Server -&gt; Client authoritative state snapshot for the receiving player itself.</summary>
public struct SelfStatusPacket : IPacketData<SelfStatusPacket>
{
    public static ushort PacketId => 0x0020;
    public uint LastInputSeq;
    public int ObjectId;
    public float X;
    public float Y;
    public short AimAngleQ;
    public byte Hp;
    public byte Ammo;
    public PlayerFlags Flags;
    public ushort Kills;
    public ushort Deaths;
    public ushort OnlinePlayers;
    public ushort VisibleCount;

    public int GetMaxByteCount() => 4 + 4 + 4 + 4 + 2 + 1 + 1 + 1 + 2 + 2 + 2 + 2;

    public bool TryWrite(ref PacketWriter writer) =>
        writer.TryWriteUInt32(LastInputSeq) &&
        writer.TryWriteInt32(ObjectId) &&
        writer.TryWriteSingle(X) &&
        writer.TryWriteSingle(Y) &&
        writer.TryWriteInt16(AimAngleQ) &&
        writer.TryWriteByte(Hp) &&
        writer.TryWriteByte(Ammo) &&
        writer.TryWriteByte((byte)Flags) &&
        writer.TryWriteUInt16(Kills) &&
        writer.TryWriteUInt16(Deaths) &&
        writer.TryWriteUInt16(OnlinePlayers) &&
        writer.TryWriteUInt16(VisibleCount);

    public static bool TryRead(ref PacketReader reader, out SelfStatusPacket packet)
    {
        packet = default;
        if (!reader.TryReadUInt32(out packet.LastInputSeq) ||
            !reader.TryReadInt32(out packet.ObjectId) ||
            !reader.TryReadSingle(out packet.X) ||
            !reader.TryReadSingle(out packet.Y) ||
            !reader.TryReadInt16(out packet.AimAngleQ) ||
            !reader.TryReadByte(out packet.Hp) ||
            !reader.TryReadByte(out packet.Ammo) ||
            !reader.TryReadByte(out byte flags) ||
            !reader.TryReadUInt16(out packet.Kills) ||
            !reader.TryReadUInt16(out packet.Deaths) ||
            !reader.TryReadUInt16(out packet.OnlinePlayers) ||
            !reader.TryReadUInt16(out packet.VisibleCount))
        {
            return false;
        }

        packet.Flags = (PlayerFlags)flags;
        return true;
    }
}

/// <summary>Server -&gt; Client directive telling the client to create/track an object entering its AOI.</summary>
public struct SpawnObjectPacket : IPacketData<SpawnObjectPacket>
{
    public static ushort PacketId => 0x0021;
    public int ObjectId;
    public float X;
    public float Y;
    public short AimAngleQ;
    public byte Hp;
    public PlayerFlags Flags;
    public string? Name;

    public int GetMaxByteCount() => 4 + 4 + 4 + 2 + 1 + 1 + PacketWriter.GetMaxStringByteCount(Name);

    public bool TryWrite(ref PacketWriter writer) =>
        writer.TryWriteInt32(ObjectId) &&
        writer.TryWriteSingle(X) &&
        writer.TryWriteSingle(Y) &&
        writer.TryWriteInt16(AimAngleQ) &&
        writer.TryWriteByte(Hp) &&
        writer.TryWriteByte((byte)Flags) &&
        writer.TryWriteString(Name);

    public static bool TryRead(ref PacketReader reader, out SpawnObjectPacket packet)
    {
        packet = default;
        if (!reader.TryReadInt32(out packet.ObjectId) ||
            !reader.TryReadSingle(out packet.X) ||
            !reader.TryReadSingle(out packet.Y) ||
            !reader.TryReadInt16(out packet.AimAngleQ) ||
            !reader.TryReadByte(out packet.Hp) ||
            !reader.TryReadByte(out byte flags) ||
            !reader.TryReadString(out packet.Name))
        {
            return false;
        }

        packet.Flags = (PlayerFlags)flags;
        return true;
    }
}

/// <summary>Compact 16-byte authoritative state update entry for a single object.</summary>
public readonly record struct ObjectStateEntry(
    int ObjectId,
    float X,
    float Y,
    short AimAngleQ,
    byte Hp,
    PlayerFlags Flags)
{
    public const int WireSize = 16;
}

/// <summary>
/// Server -&gt; Client batched directive updating all moved/changed objects inside the client's AOI in a single frame.
/// </summary>
public struct BatchMoveObjectsPacket : IPacketData<BatchMoveObjectsPacket>
{
    public static ushort PacketId => 0x0022;
    public ObjectStateEntry[]? Entries;
    public int Count;

    public int GetMaxByteCount() => 2 + (Count * ObjectStateEntry.WireSize);

    public bool TryWrite(ref PacketWriter writer)
    {
        if (Entries is null || Count < 0 || Count > Entries.Length || Count > ushort.MaxValue)
        {
            return false;
        }

        if (!writer.TryWriteUInt16((ushort)Count))
        {
            return false;
        }

        for (int i = 0; i < Count; i++)
        {
            ObjectStateEntry e = Entries[i];
            if (!writer.TryWriteInt32(e.ObjectId) ||
                !writer.TryWriteSingle(e.X) ||
                !writer.TryWriteSingle(e.Y) ||
                !writer.TryWriteInt16(e.AimAngleQ) ||
                !writer.TryWriteByte(e.Hp) ||
                !writer.TryWriteByte((byte)e.Flags))
            {
                return false;
            }
        }

        return true;
    }

    public static bool TryRead(ref PacketReader reader, out BatchMoveObjectsPacket packet)
    {
        packet = default;
        if (!reader.TryReadUInt16(out ushort count))
        {
            return false;
        }

        if (count == 0)
        {
            packet.Entries = [];
            packet.Count = 0;
            return true;
        }

        if (reader.Remaining < count * ObjectStateEntry.WireSize)
        {
            return false;
        }

        var entries = new ObjectStateEntry[count];
        for (int i = 0; i < count; i++)
        {
            if (!reader.TryReadInt32(out int id) ||
                !reader.TryReadSingle(out float x) ||
                !reader.TryReadSingle(out float y) ||
                !reader.TryReadInt16(out short aim) ||
                !reader.TryReadByte(out byte hp) ||
                !reader.TryReadByte(out byte flags))
            {
                return false;
            }

            entries[i] = new ObjectStateEntry(id, x, y, aim, hp, (PlayerFlags)flags);
        }

        packet.Entries = entries;
        packet.Count = count;
        return true;
    }
}

/// <summary>Server -&gt; Client directive instructing nearby clients to draw a validated gun tracer.</summary>
public struct ShotFiredPacket : IPacketData<ShotFiredPacket>
{
    public static ushort PacketId => 0x0023;
    public int ShooterId;
    public float FromX;
    public float FromY;
    public float ToX;
    public float ToY;
    public HitKind HitKind;

    public int GetMaxByteCount() => 4 + 4 + 4 + 4 + 4 + 1;

    public bool TryWrite(ref PacketWriter writer) =>
        writer.TryWriteInt32(ShooterId) &&
        writer.TryWriteSingle(FromX) &&
        writer.TryWriteSingle(FromY) &&
        writer.TryWriteSingle(ToX) &&
        writer.TryWriteSingle(ToY) &&
        writer.TryWriteByte((byte)HitKind);

    public static bool TryRead(ref PacketReader reader, out ShotFiredPacket packet)
    {
        packet = default;
        if (!reader.TryReadInt32(out packet.ShooterId) ||
            !reader.TryReadSingle(out packet.FromX) ||
            !reader.TryReadSingle(out packet.FromY) ||
            !reader.TryReadSingle(out packet.ToX) ||
            !reader.TryReadSingle(out packet.ToY) ||
            !reader.TryReadByte(out byte hit))
        {
            return false;
        }

        packet.HitKind = (HitKind)hit;
        return true;
    }
}

/// <summary>Server -&gt; Client directive informing nearby clients that an object took validated damage (or died).</summary>
public struct ObjectDamagedPacket : IPacketData<ObjectDamagedPacket>
{
    public static ushort PacketId => 0x0024;
    public int ObjectId;
    public int AttackerId;
    public byte NewHp;
    public bool Killed;

    public int GetMaxByteCount() => 4 + 4 + 1 + 1;

    public bool TryWrite(ref PacketWriter writer) =>
        writer.TryWriteInt32(ObjectId) &&
        writer.TryWriteInt32(AttackerId) &&
        writer.TryWriteByte(NewHp) &&
        writer.TryWriteBool(Killed);

    public static bool TryRead(ref PacketReader reader, out ObjectDamagedPacket packet)
    {
        packet = default;
        return reader.TryReadInt32(out packet.ObjectId) &&
               reader.TryReadInt32(out packet.AttackerId) &&
               reader.TryReadByte(out packet.NewHp) &&
               reader.TryReadBool(out packet.Killed);
    }
}

/// <summary>Server -&gt; Client directive telling the client to remove an object from its view.</summary>
public struct DespawnObjectPacket : IPacketData<DespawnObjectPacket>
{
    public static ushort PacketId => 0x0025;
    public int ObjectId;
    public DespawnReason Reason;

    public int GetMaxByteCount() => 4 + 1;

    public bool TryWrite(ref PacketWriter writer) =>
        writer.TryWriteInt32(ObjectId) &&
        writer.TryWriteByte((byte)Reason);

    public static bool TryRead(ref PacketReader reader, out DespawnObjectPacket packet)
    {
        packet = default;
        if (!reader.TryReadInt32(out packet.ObjectId) ||
            !reader.TryReadByte(out byte reason))
        {
            return false;
        }

        packet.Reason = (DespawnReason)reason;
        return true;
    }
}
