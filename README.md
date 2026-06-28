# DuneNetworkingApplicationDemo

Demonstration application for the DuneNetworkingApplicationInfrastructure library.

Exercises the exposed application APIs — `DuneServer`, `DuneClient`, `DuneApplication` abstractions — exactly as a consuming application would.

## Projects

| Project | Description | Target |
|---------|-------------|--------|
| DemoPackets | Demo packet types (ping/pong, etc.) | netstandard2.1 |
| DemoServer | Console app using `DuneServer` | net8.0 |
| DemoClient | Console app using `DuneClient` | net8.0 |

## Building

```bash
dotnet build DuneNetworkingApplicationDemo.sln
```

## Running

```bash
# Start server
dotnet run --project DemoServer

# In another terminal, start client
dotnet run --project DemoClient
```