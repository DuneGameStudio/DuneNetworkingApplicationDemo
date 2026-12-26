namespace DemoShared;

/// <summary>Shared simulation and map constants for the server-authoritative 2D shooter PoC.</summary>
public static class GameConstants
{
    public const int DefaultPort = 7777;
    public const int DefaultWebPort = 8080;
    public const int DefaultMapSeed = 20261224;
    public const int DefaultTilesPerSide = 256;
    public const int DefaultTileSize = 64; // 256 * 64 = 16,384 x 16,384 world units
    public const int DefaultTickRateHz = 20;

    public const float PlayerRadius = 18f;
    public const float MoveSpeed = 240f;       // world units / second
    public const float GunRange = 560f;
    public const float AoiRadius = 640f;       // spatial interest radius
    public const int MaxVisibleObjects = 64;   // bounded per-player network fan-out
    public const int SpatialCellSize = 256;    // 64 x 64 cells across 16,384 map

    public const byte MaxHp = 100;
    public const byte ShotDamage = 25;
    public const byte MaxAmmo = 12;

    public const double FireCooldownSeconds = 0.20;
    public const double ReloadDurationSeconds = 1.25;
    public const double RespawnDelaySeconds = 2.00;
    public const double SpawnProtectionSeconds = 1.00;
    public const double RemoteObjectExpirySeconds = 3.00;
    public const int FullRefreshIntervalTicks = 20;
    public const float MuzzleOffset = 22f;
}
