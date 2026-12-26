namespace DemoShared;

/// <summary>
/// Deterministic procedurally generated massive 2D grid map.
/// Both server and client generate the exact same wall layout from <see cref="Seed"/> (0 bytes of map transfer).
/// </summary>
public sealed class WorldMap
{
    private const int SectorTiles = 16;
    private readonly byte[] _solid;

    public WorldMap(
        int seed = GameConstants.DefaultMapSeed,
        int tilesPerSide = GameConstants.DefaultTilesPerSide,
        int tileSize = GameConstants.DefaultTileSize)
    {
        if (tilesPerSide < SectorTiles || tilesPerSide > 1_024 || tilesPerSide % SectorTiles != 0)
        {
            throw new ArgumentOutOfRangeException(nameof(tilesPerSide), tilesPerSide, "Must be in [16, 1024] and a multiple of 16.");
        }

        if (tileSize <= 0)
        {
            throw new ArgumentOutOfRangeException(nameof(tileSize), tileSize, "Tile size must be positive.");
        }

        Seed = seed;
        TilesPerSide = tilesPerSide;
        TileSize = tileSize;
        WorldSize = checked(tilesPerSide * tileSize);
        _solid = new byte[checked(tilesPerSide * tilesPerSide)];

        Generate();
    }

    public int Seed { get; }
    public int TilesPerSide { get; }
    public int TileSize { get; }
    public int WorldSize { get; }

    public bool IsSolidTile(int tx, int ty)
    {
        if ((uint)tx >= (uint)TilesPerSide || (uint)ty >= (uint)TilesPerSide)
        {
            return true;
        }

        return _solid[(ty * TilesPerSide) + tx] != 0;
    }

    public bool IsBlockedCircle(float x, float y, float radius)
    {
        int minTx = (int)MathF.Floor((x - radius) / TileSize);
        int maxTx = (int)MathF.Floor((x + radius) / TileSize);
        int minTy = (int)MathF.Floor((y - radius) / TileSize);
        int maxTy = (int)MathF.Floor((y + radius) / TileSize);

        float rSq = radius * radius;
        for (int ty = minTy; ty <= maxTy; ty++)
        {
            for (int tx = minTx; tx <= maxTx; tx++)
            {
                if (!IsSolidTile(tx, ty))
                {
                    continue;
                }

                float rectMinX = tx * TileSize;
                float rectMinY = ty * TileSize;
                float closestX = Math.Clamp(x, rectMinX, rectMinX + TileSize);
                float closestY = Math.Clamp(y, rectMinY, rectMinY + TileSize);
                float dx = x - closestX;
                float dy = y - closestY;
                if ((dx * dx) + (dy * dy) < rSq)
                {
                    return true;
                }
            }
        }

        return false;
    }

    public (float X, float Y) MoveWithSliding(float x, float y, float dx, float dy, float radius)
    {
        float maxCoord = WorldSize - TileSize - radius;
        float minCoord = TileSize + radius;

        float nextX = Math.Clamp(x + dx, minCoord, maxCoord);
        if (!IsBlockedCircle(nextX, y, radius))
        {
            x = nextX;
        }

        float nextY = Math.Clamp(y + dy, minCoord, maxCoord);
        if (!IsBlockedCircle(x, nextY, radius))
        {
            y = nextY;
        }

        return (x, y);
    }

    public (float X, float Y) FindOpenSpawnPoint(ref uint rngState, float radius = GameConstants.PlayerRadius)
    {
        int inner = TilesPerSide - 4;
        for (int attempt = 0; attempt < 256; attempt++)
        {
            int tx = 2 + (int)(NextUInt(ref rngState) % (uint)inner);
            int ty = 2 + (int)(NextUInt(ref rngState) % (uint)inner);
            float cx = (tx + 0.5f) * TileSize;
            float cy = (ty + 0.5f) * TileSize;
            if (!IsBlockedCircle(cx, cy, radius + 6f))
            {
                return (cx, cy);
            }
        }

        // Deterministic scan fallback so odd sector counts never spawn inside walls.
        for (int ty = 1; ty < TilesPerSide - 1; ty++)
        {
            for (int tx = 1; tx < TilesPerSide - 1; tx++)
            {
                float cx = (tx + 0.5f) * TileSize;
                float cy = (ty + 0.5f) * TileSize;
                if (!IsBlockedCircle(cx, cy, radius + 6f))
                {
                    return (cx, cy);
                }
            }
        }

        for (int ty = 1; ty < TilesPerSide - 1; ty++)
        {
            for (int tx = 1; tx < TilesPerSide - 1; tx++)
            {
                float cx = (tx + 0.5f) * TileSize;
                float cy = (ty + 0.5f) * TileSize;
                if (!IsBlockedCircle(cx, cy, radius))
                {
                    return (cx, cy);
                }
            }
        }

        for (int ty = 1; ty < TilesPerSide - 1; ty++)
        {
            for (int tx = 1; tx < TilesPerSide - 1; tx++)
            {
                if (!IsSolidTile(tx, ty))
                {
                    return ((tx + 0.5f) * TileSize, (ty + 0.5f) * TileSize);
                }
            }
        }

        throw new InvalidOperationException("WorldMap contains no open spawn tile.");
    }

    /// <summary>
    /// Steps a ray through the tile grid (fast Amanatides &amp; Woo DDA) and returns the first solid wall distance.
    /// </summary>
    public bool RaycastWall(float x0, float y0, float dirX, float dirY, float maxDist, out float hitDist)
    {
        if (IsSolidTile((int)MathF.Floor(x0 / TileSize), (int)MathF.Floor(y0 / TileSize)))
        {
            hitDist = 0f;
            return true;
        }

        int tx = (int)MathF.Floor(x0 / TileSize);
        int ty = (int)MathF.Floor(y0 / TileSize);

        int stepX = dirX > 0f ? 1 : (dirX < 0f ? -1 : 0);
        int stepY = dirY > 0f ? 1 : (dirY < 0f ? -1 : 0);

        float tDeltaX = stepX != 0 ? MathF.Abs(TileSize / dirX) : float.PositiveInfinity;
        float tDeltaY = stepY != 0 ? MathF.Abs(TileSize / dirY) : float.PositiveInfinity;

        float nextBoundaryX = stepX > 0 ? (tx + 1) * TileSize : tx * TileSize;
        float nextBoundaryY = stepY > 0 ? (ty + 1) * TileSize : ty * TileSize;

        float tMaxX = stepX != 0 ? (nextBoundaryX - x0) / dirX : float.PositiveInfinity;
        float tMaxY = stepY != 0 ? (nextBoundaryY - y0) / dirY : float.PositiveInfinity;

        while (true)
        {
            float dist;
            if (tMaxX < tMaxY)
            {
                dist = tMaxX;
                tx += stepX;
                tMaxX += tDeltaX;
            }
            else
            {
                dist = tMaxY;
                ty += stepY;
                tMaxY += tDeltaY;
            }

            if (dist >= maxDist)
            {
                hitDist = maxDist;
                return false;
            }

            if (IsSolidTile(tx, ty))
            {
                hitDist = MathF.Max(0f, dist);
                return true;
            }
        }
    }

    public static uint NextUInt(ref uint state)
    {
        uint x = state == 0 ? 0x6D2B79F5u : state;
        x ^= x << 13;
        x ^= x >> 17;
        x ^= x << 5;
        state = x;
        return x;
    }

    private void Generate()
    {
        // Solid outer perimeter.
        for (int i = 0; i < TilesPerSide; i++)
        {
            SetSolid(i, 0);
            SetSolid(i, TilesPerSide - 1);
            SetSolid(0, i);
            SetSolid(TilesPerSide - 1, i);
        }

        int sectorsPerSide = TilesPerSide / SectorTiles;
        uint rng = (uint)Seed;
        if (rng == 0)
        {
            rng = 1;
        }

        for (int sy = 0; sy < sectorsPerSide; sy++)
        {
            for (int sx = 0; sx < sectorsPerSide; sx++)
            {
                int ox = sx * SectorTiles;
                int oy = sy * SectorTiles;
                uint pattern = NextUInt(ref rng) % 5;

                // Keep every sector's outer 2-tile ring open so all sectors connect cleanly.
                switch (pattern)
                {
                    case 0:
                        // Four symmetric cover pillars (classic arena sightlines).
                        SetRect(ox + 4, oy + 4, 2, 2);
                        SetRect(ox + 10, oy + 4, 2, 2);
                        SetRect(ox + 4, oy + 10, 2, 2);
                        SetRect(ox + 10, oy + 10, 2, 2);
                        break;

                    case 1:
                        // Open room with wide doorways on all 4 sides.
                        SetRect(ox + 3, oy + 3, 3, 1);
                        SetRect(ox + 10, oy + 3, 3, 1);
                        SetRect(ox + 3, oy + 12, 3, 1);
                        SetRect(ox + 10, oy + 12, 3, 1);
                        SetRect(ox + 3, oy + 4, 1, 2);
                        SetRect(ox + 3, oy + 10, 1, 2);
                        SetRect(ox + 12, oy + 4, 1, 2);
                        SetRect(ox + 12, oy + 10, 1, 2);
                        break;

                    case 2:
                        // Staggered horizontal cover walls.
                        SetRect(ox + 3, oy + 5, 5, 1);
                        SetRect(ox + 8, oy + 10, 5, 1);
                        break;

                    case 3:
                        // Central bunker pillar with L-shaped flanks.
                        SetRect(ox + 7, oy + 7, 2, 2);
                        SetRect(ox + 3, oy + 3, 2, 1);
                        SetRect(ox + 3, oy + 4, 1, 1);
                        SetRect(ox + 11, oy + 12, 2, 1);
                        SetRect(ox + 12, oy + 11, 1, 1);
                        break;

                    default:
                        // Sparse open courtyard with 2 angled blocks.
                        SetRect(ox + 5, oy + 8, 2, 1);
                        SetRect(ox + 9, oy + 6, 1, 2);
                        break;
                }
            }
        }
    }

    private void SetRect(int x, int y, int w, int h)
    {
        for (int dy = 0; dy < h; dy++)
        {
            for (int dx = 0; dx < w; dx++)
            {
                SetSolid(x + dx, y + dy);
            }
        }
    }

    private void SetSolid(int tx, int ty)
    {
        if ((uint)tx < (uint)TilesPerSide && (uint)ty < (uint)TilesPerSide)
        {
            _solid[(ty * TilesPerSide) + tx] = 1;
        }
    }
}
