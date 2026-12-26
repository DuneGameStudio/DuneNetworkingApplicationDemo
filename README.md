# Dune Authoritative 2D Arena Demo (`DuneNetworkingDemoUDP` Branch)

[![Version](https://img.shields.io/badge/version-1.0.0--udp-blue.svg)](#)
[![License: MIT](https://img.shields.io/badge/license-MIT-green.svg)](LICENSE)
[![.NET](https://img.shields.io/badge/.NET-11.0-512BD4.svg)](https://dotnet.microsoft.com/)
[![C#](https://img.shields.io/badge/C%23-15-239120.svg)](#)
[![Built With](https://img.shields.io/badge/built%20with-DuneNetworkingUDP%20%2B%20Infra%20UDP-success.svg)](#)

A lightweight, **server-authoritative top-down 2D shooter proof of concept** running entirely over unreliable-sequenced **UDP** via [`DuneNetworkingUDP`](https://github.com/DuneGameStudio/DuneNetworkingUDP) and the `DuneNetworkingInfrastructureUDP` branch of `DuneNetworkingApplicationInfrastructure` (zero extra NuGet dependencies in `src/`).

> **Branch note:** This `DuneNetworkingDemoUDP` branch mirrors the `main` TCP demo while eliminating Head-of-Line blocking for movement, aim, and combat state snapshots.

## What It Shows

- **100% server-authoritative over UDP:** Clients only send compact 9-byte payload `ActionIntentPacket` requests (`MoveX`, `MoveY`, `AimAngle`, `Fire` / `Reload`) in `UnreliableSequenced` mode. Clients never send positions, hits, ammo, or health.
- **Per-object directives:** The server validates every intent on a single-threaded fixed-tick loop driven by `ManualPumpDispatcher<GameWorld>` (zero simulation locks) and packs per-tick observer updates (`SpawnObject`, `BatchMoveObjects`, `DespawnObject`, `SelfStatus`) via `DunePeer.SendBatch(1100, ...)`, with periodic full-AOI refreshes and client-side ghost expiry for self-healing over lossy UDP.
- **MTU-safe replication:** Even a full 64-player `BatchMoveObjectsPacket` (`1,028 B`) fits inside `DuneNetworkingUDP`'s default `1,200 B` MTU (`1,187 B` payload) — zero IP fragmentation even with `DatagramAesGcmPacketCipher` (`+24 B`).
- **Massive deterministic map:** Seeded `16,384 × 16,384` map (`256 × 256` tiles, `0` bytes map transfer), spatial hash grid (`256`-unit cells), and AOI-cap bypass (`mustNotifyA` / `mustNotifyB`) so shooter/victim notifications aren't skipped in dense crowds (still sent over unreliable-sequenced UDP, not reliable transport).

## Projects

- **`src/DemoShared`**: Deterministic `WorldMap` generator, sliding collision, Amanatides & Woo DDA raycast, and `IPacketData` / `ICorrelatedPacketData` structs.
- **`src/DemoServer`**: Fixed-tick (`20 Hz`) authoritative dual-stack `DuneServer<GameWorld>` over `UdpNetworkHost` (with Linux `SO_REUSEPORT` receive scaling).
- **`src/DemoClient`**: Real UDP `DuneClient<ClientState>` (with `JoinRequest` retries and auto-rejoin on reconnect) + minimal zero-dependency localhost WebSocket/Canvas viewer (`WASD` move, mouse aim, click/space shoot, `R` reload).
- **`src/DemoBots`**: Spawns `N` real concurrent `DuneClient` UDP bots moving and shooting across the map.
- **`tests/DemoTests`**: Deterministic map/collision/combat tests, lossy/reordering/duplicating WAN proxy arena test, dual-stack `localhost` test, and a **1,000-player live UDP loopback test**.

## Prerequisites

- `.NET 11` SDK (`net11.0`, 64-bit)
- Sibling checkouts of `DuneNetworkingUDP` and `DuneNetworkingApplicationInfrastructure` (checked out on branch `DuneNetworkingInfrastructureUDP`)

## Build & Test

```bash
dotnet build DuneNetworkingApplicationDemo.sln -c Release
dotnet test -c Release
```

## How to Run

```bash
# 1. Start the authoritative UDP server
dotnet run -c Release --project src/DemoServer -- --port 7777 --max-connections 4096

# 2. (Optional) Spawn 2,000 real UDP bots in another terminal (on Linux, raise open-file limit first)
ulimit -n 4096
dotnet run -c Release --project src/DemoBots -- --bots 2000 --host 127.0.0.1 --port 7777 --duration 15

# 3. Play in your browser (connects a real DuneClient over UDP to DemoServer)
dotnet run -c Release --project src/DemoClient -- --host 127.0.0.1 --port 7777 --web-port 8080
# Open http://127.0.0.1:8080/
```

## License

Licensed under the [MIT License](LICENSE) — free to use, modify, and distribute (including commercially) as long as the copyright notice (`Abdulrahman Hashem, Dune Game Studio`) and license text are included.
