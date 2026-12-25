using System.Diagnostics;
using System.Net;
using DemoClient;
using DemoShared;
using DuneNetworkingUDP;
using DuneNetworkingInfrastructure;
using DuneNetworkingInfrastructure.Correlation;
using DuneNetworkingInfrastructure.Dispatch;
using DuneNetworkingInfrastructure.Peers;

string host = GetStringArg(args, "--host", "127.0.0.1");
int port = GetIntArg(args, "--port", GameConstants.DefaultPort);
int webPort = GetIntArg(args, "--web-port", GameConstants.DefaultWebPort);
string name = GetStringArg(args, "--name", $"Player{Random.Shared.Next(100, 999)}");

var state = new ClientState();
var registry = ClientState.CreateRegistry();
using var pump = new ManualPumpDispatcher<ClientState>();

using var cts = new CancellationTokenSource();
Console.CancelKeyPress += (_, e) =>
{
    e.Cancel = true;
    cts.Cancel();
};

await using var client = new DuneClient<ClientState>(
    state,
    registry,
    pump,
    new DuneClientOptions<ClientState>
    {
        RemoteEndPoint = new DnsEndPoint(host, port),
        Transport = new UdpNetworkHostOptions
        {
            MaxConnections = 1,
            MaxDatagramBytes = UdpNetworkHostOptions.DefaultDatagramBytes,
        },
        Reconnect = new ReconnectPolicy { Enabled = true, MaxAttempts = 5 },
    });

Console.WriteLine($"Connecting via UDP to DemoServer {host}:{port} as '{name}'...");
UdpConnectResult conn = await client.ConnectAsync(cts.Token);
if (!conn.IsSuccess)
{
    Console.Error.WriteLine($"Failed to connect: {conn.SocketError} (TimedOut={conn.TimedOut})");
    return;
}

DunePeer<ClientState>? joinedPeer = client.Peer;
JoinResponse? initialJoin = await TryJoinWithRetriesAsync(client, pump, name, cts.Token);
if (initialJoin is null)
{
    Console.Error.WriteLine("Join rejected or timed out after retries.");
    return;
}

state.ApplyJoin(initialJoin.Value);

await using var bridge = new BrowserBridge(webPort, state);
bridge.Start();
Console.WriteLine($"Joined over UDP as Player #{state.MyPlayerId}! Open {bridge.Url} in your browser to play.");

const double FrameSeconds = 1.0 / 30.0;
long frameTicks = (long)(FrameSeconds * Stopwatch.Frequency);
long nextFrame = Stopwatch.GetTimestamp();

while (!cts.IsCancellationRequested &&
       client.State is ClientConnectionState.Connected or ClientConnectionState.Reconnecting)
{
    pump.Pump();
    state.AdvanceClock(FrameSeconds);

    DunePeer<ClientState>? activePeer = client.Peer;
    if (activePeer is not null && activePeer.IsConnected)
    {
        // Re-join cleanly if the client reconnected onto a fresh UDP session.
        if (!ReferenceEquals(activePeer, joinedPeer))
        {
            JoinResponse? reJoin = await TryJoinWithRetriesAsync(client, pump, name, cts.Token);
            if (reJoin is not null)
            {
                state.ApplyJoin(reJoin.Value);
                joinedPeer = activePeer;
                Console.WriteLine($"Reconnected and re-joined as Player #{state.MyPlayerId}!");
            }
        }
        else
        {
            ActionIntentPacket intent = state.ConsumeNextIntent();
            client.Send(in intent);
        }
    }

    await bridge.PushSnapshotAsync();

    nextFrame += frameTicks;
    long rem = nextFrame - Stopwatch.GetTimestamp();
    if (rem > 0)
    {
        int ms = (int)((rem * 1000) / Stopwatch.Frequency);
        if (ms > 0)
        {
            try
            {
                await Task.Delay(ms, cts.Token);
            }
            catch (OperationCanceledException)
            {
                break;
            }
        }
    }
    else
    {
        nextFrame = Stopwatch.GetTimestamp();
    }
}

await client.DisconnectAsync();

static async Task<JoinResponse?> TryJoinWithRetriesAsync(
    DuneClient<ClientState> client,
    ManualPumpDispatcher<ClientState> pump,
    string playerName,
    CancellationToken ct)
{
    const int MaxAttempts = 5;
    for (int attempt = 0; attempt < MaxAttempts && !ct.IsCancellationRequested && client.IsConnected; attempt++)
    {
        ValueTask<CorrelationResult<JoinResponse>> joinTask = client.SendRequestAsync<JoinRequest, JoinResponse>(
            new JoinRequest { Name = playerName },
            TimeSpan.FromSeconds(1),
            cancellationToken: ct);

        while (!joinTask.IsCompleted)
        {
            pump.Pump();
            try
            {
                await Task.Delay(5, ct);
            }
            catch (OperationCanceledException)
            {
                return null;
            }
        }

        CorrelationResult<JoinResponse> joinRes = await joinTask;
        if (joinRes.IsSuccess)
        {
            return joinRes.Response.Accepted ? joinRes.Response : null;
        }
    }

    return null;
}

static string GetStringArg(string[] args, string name, string fallback)
{
    for (int i = 0; i < args.Length - 1; i++)
    {
        if (string.Equals(args[i], name, StringComparison.OrdinalIgnoreCase))
        {
            return args[i + 1];
        }
    }

    return fallback;
}

static int GetIntArg(string[] args, string name, int fallback)
{
    for (int i = 0; i < args.Length - 1; i++)
    {
        if (string.Equals(args[i], name, StringComparison.OrdinalIgnoreCase) &&
            int.TryParse(args[i + 1], out int value))
        {
            return value;
        }
    }

    return fallback;
}
