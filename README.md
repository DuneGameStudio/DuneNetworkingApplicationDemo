# Dune Authoritative 2D Arena Demo

[![Version](https://img.shields.io/badge/version-1.0.0-blue.svg)](#)
[![License: MIT](https://img.shields.io/badge/license-MIT-green.svg)](LICENSE)
[![.NET](https://img.shields.io/badge/.NET-11.0-512BD4.svg)](https://dotnet.microsoft.com/)
[![C#](https://img.shields.io/badge/C%23-15-239120.svg)](#)
[![Built With](https://img.shields.io/badge/built%20with-DuneNetworking%20v1.0.0%20%2B%20Infra%20v1.0.0-success.svg)](#)

A lightweight, **server-authoritative top-down 2D shooter proof of concept** built on **`DuneNetworking` v1.0.0** and **`DuneNetworkingInfrastructure` v1.0.0** (zero extra NuGet dependencies in `src/`).

## What It Shows

- **100% server-authoritative:** Clients only send compact 9-byte `ActionIntentPacket` payload requests (`Seq`, `MoveX`, `MoveY`, `AimAngleQ`, `Fire` / `Reload`). Clients never send positions, hits, ammo, or health.
- **Per-object directives:** The server validates every intent on a single-threaded fixed-tick loop driven by `ManualPumpDispatcher<GameWorld>` (zero simulation locks) and sends exact directives (`SpawnObject`, `BatchMoveObjects`, `ShotFired`, `ObjectDamaged`, `DespawnObject`, `SelfStatus`).
- **Massive deterministic map:** Seeded `16,384 × 16,384` map (`256 × 256` tiles, generated identically on server and client with `0` bytes of map transfer), spatial hash grid (`256`-unit cells), and AOI-scoped batched replication capped per player.

## Projects

- **`src/DemoShared`**: Deterministic `WorldMap` generator, sliding collision, Amanatides & Woo DDA raycast, and `IPacketData` / `ICorrelatedPacketData` structs.
- **`src/DemoServer`**: Fixed-tick (`20 Hz`) authoritative `DuneServer<GameWorld>`.
- **`src/DemoClient`**: Real `DuneClient<ClientState>` + minimal zero-dependency localhost WebSocket/Canvas viewer (`WASD` move, mouse aim, click/space shoot, `R` reload).
- **`src/DemoBots`**: Spawns `N` real concurrent `DuneClient` TCP bots moving and shooting across the map.
- **`tests/DemoTests`**: Deterministic map/collision/combat validation tests plus a **1,000-player live TCP loopback test**.

## Prerequisites

- `.NET 11` SDK (`net11.0`, 64-bit)
- Sibling checkouts of `DuneNetworking` and `DuneNetworkingApplicationInfrastructure`

## Build & Test

```bash
dotnet build DuneNetworkingApplicationDemo.sln -c Release
dotnet test -c Release
```

## How to Run

```bash
# 1. Start the authoritative server (defaults: --port 7777 --max-connections 4096 --tick-hz 20 --tiles 256)
dotnet run -c Release --project src/DemoServer -- --port 7777 --max-connections 4096 --tick-hz 20 --tiles 256

# 2. (Optional) Spawn 2,000 real TCP bots in another terminal
dotnet run -c Release --project src/DemoBots -- --bots 2000 --host 127.0.0.1 --port 7777 --duration 15 --input-hz 10

# 3. Play in your browser (connects a real DuneClient over TCP to DemoServer)
dotnet run -c Release --project src/DemoClient -- --host 127.0.0.1 --port 7777 --web-port 8080
# Open http://127.0.0.1:8080/
```

## License

Licensed under the [MIT License](LICENSE) — free to use, modify, and distribute (including commercially) as long as the copyright notice (`Abdulrahman Hashem, Dune Game Studio`) and license text are included.
