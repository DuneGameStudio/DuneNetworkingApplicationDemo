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
if (!TryGetIntArg(args, "--port", GameConstants.DefaultPort, out int port) || port is < 1 or > 65_535)
{
    Console.Error.WriteLine("Invalid --port: expected integer in [1, 65535].");
    return 1;
}

if (!TryGetIntArg(args, "--web-port", GameConstants.DefaultWebPort, out int webPort) || webPort is < 1 or > 65_535)
{
    Console.Error.WriteLine("Invalid --web-port: expected integer in [1, 65535].");
    return 1;
}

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
UdpConnectResult conn;
try
{
    conn = await client.ConnectAsync(cts.Token);
}
catch (OperationCanceledException)
{
    return 0;
}

if (!conn.IsSuccess)
{
    Console.Error.WriteLine($"Failed to connect: {conn.SocketError} (TimedOut={conn.TimedOut})");
    return 1;
}

DunePeer<ClientState>? joinedPeer = client.Peer;
JoinResponse? initialJoin = await TryJoinWithRetriesAsync(client, pump, name, maxAttempts: 5, cts.Token);
if (initialJoin is null)
{
    if (cts.IsCancellationRequested)
    {
        return 0;
    }

    Console.Error.WriteLine("Join rejected or timed out after retries.");
    return 1;
}

if (!state.ApplyJoin(initialJoin.Value))
{
    Console.Error.WriteLine("Server returned invalid join parameters.");
    return 1;
}

await using var bridge = new BrowserBridge(webPort, state);
bridge.Start();
Console.WriteLine($"Joined over UDP as Player #{state.MyPlayerId}! Open {bridge.Url} in your browser to play.");

const double FrameSeconds = 1.0 / 30.0;
const int MaxReJoinAttempts = 5;
long frameTicks = (long)(FrameSeconds * Stopwatch.Frequency);
long nextFrame = Stopwatch.GetTimestamp();
DunePeer<ClientState>? reJoinPeer = null;
int reJoinAttempts = 0;
long nextReJoinAt = 0;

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
            if (!ReferenceEquals(activePeer, reJoinPeer))
            {
                reJoinPeer = activePeer;
                reJoinAttempts = 0;
                nextReJoinAt = 0;
            }

            if (reJoinAttempts >= MaxReJoinAttempts)
            {
                Console.Error.WriteLine("Reconnect re-join failed after maximum retries.");
                break;
            }

            if (Stopwatch.GetTimestamp() >= nextReJoinAt)
            {
                (JoinResponse? response, bool rejected) = await TryJoinOnceAsync(client, pump, name, cts.Token);
                if (cts.IsCancellationRequested)
                {
                    break;
                }

                if (rejected)
                {
                    Console.Error.WriteLine("Reconnect re-join was rejected by the server.");
                    break;
                }

                if (response is not null)
                {
                    if (!state.ApplyJoin(response.Value))
                    {
                        Console.Error.WriteLine("Server returned invalid join parameters on reconnect.");
                        break;
                    }

                    joinedPeer = activePeer;
                    reJoinPeer = null;
                    reJoinAttempts = 0;
                    nextReJoinAt = 0;
                    Console.WriteLine($"Reconnected and re-joined as Player #{state.MyPlayerId}!");
                }
                else
                {
                    reJoinAttempts++;
                    long backoffMs = 250L * reJoinAttempts;
                    nextReJoinAt = Stopwatch.GetTimestamp() + ((backoffMs * Stopwatch.Frequency) / 1_000);
                }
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
return 0;

static async Task<(JoinResponse? Response, bool Rejected)> TryJoinOnceAsync(
    DuneClient<ClientState> client,
    ManualPumpDispatcher<ClientState> pump,
    string playerName,
    CancellationToken ct)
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
            return (null, false);
        }
    }

    CorrelationResult<JoinResponse> joinRes = await joinTask;
    if (!joinRes.IsSuccess)
    {
        return (null, false);
    }

    return joinRes.Response.Accepted ? (joinRes.Response, false) : (null, true);
}

static async Task<JoinResponse?> TryJoinWithRetriesAsync(
    DuneClient<ClientState> client,
    ManualPumpDispatcher<ClientState> pump,
    string playerName,
    int maxAttempts,
    CancellationToken ct)
{
    for (int attempt = 0; attempt < maxAttempts && !ct.IsCancellationRequested && client.IsConnected; attempt++)
    {
        (JoinResponse? response, bool rejected) = await TryJoinOnceAsync(client, pump, playerName, ct);
        if (rejected)
        {
            return null;
        }

        if (response is not null)
        {
            return response;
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

static bool TryGetIntArg(string[] args, string name, int fallback, out int value)
{
    for (int i = 0; i < args.Length - 1; i++)
    {
        if (string.Equals(args[i], name, StringComparison.OrdinalIgnoreCase))
        {
            return int.TryParse(args[i + 1], out value);
        }
    }

    value = fallback;
    return true;
}
