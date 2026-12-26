using System.Diagnostics;
using System.Net;
using DemoClient;
using DemoShared;
using DuneNetworking;
using DuneNetworkingInfrastructure;
using DuneNetworkingInfrastructure.Correlation;
using DuneNetworkingInfrastructure.Dispatch;
using DuneNetworkingInfrastructure.Peers;

if (!TryGetStringArg(args, "--host", "127.0.0.1", out string host) ||
    !TryGetIntArg(args, "--port", GameConstants.DefaultPort, 1, 65_535, out int port) ||
    !TryGetIntArg(args, "--web-port", GameConstants.DefaultWebPort, 1, 65_535, out int webPort) ||
    !TryGetStringArg(args, "--name", $"Player{Random.Shared.Next(100, 999)}", out string name))
{
    return 1;
}

if (string.IsNullOrWhiteSpace(host))
{
    Console.Error.WriteLine("Invalid --host value: cannot be empty or whitespace.");
    return 1;
}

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
        Transport = new NetworkHostOptions
        {
            MaxConnections = 1,
            PreAllocatedConnections = 1,
            ReceiveBufferBytes = 65_536,
            SendBufferBytes = 16_384,
            MaxPayloadLength = 4_096,
        },
        Reconnect = new ReconnectPolicy { Enabled = true, MaxAttempts = 5 },
    });

Console.WriteLine($"Connecting to DemoServer {host}:{port} as '{name}'...");
ConnectResult conn;
try
{
    conn = await client.ConnectAsync(cts.Token);
}
catch (OperationCanceledException)
{
    Console.WriteLine("Connection canceled.");
    return 0;
}

if (!conn.IsSuccess)
{
    Console.Error.WriteLine($"Failed to connect: {conn.SocketError} (TimedOut={conn.TimedOut})");
    return 1;
}

DunePeer<ClientState>? joinedPeer = client.Peer;
JoinOutcome initialJoin = await TryJoinAsync(client, pump, name, cts.Token);
if (cts.IsCancellationRequested)
{
    await client.DisconnectAsync();
    return 0;
}

if (initialJoin.Response is null)
{
    Console.Error.WriteLine(initialJoin.ExplicitlyRejected ? "Join rejected by server." : "Join failed.");
    await client.DisconnectAsync();
    return 1;
}

state.ApplyJoin(initialJoin.Response.Value);

await using var bridge = new BrowserBridge(webPort, state);
bridge.Start();
Console.WriteLine($"Joined as Player #{state.MyPlayerId}! Open {bridge.Url} in your browser to play.");

const double FrameSeconds = 1.0 / 30.0;
const int MaxReJoinAttempts = 5;
long frameTicks = (long)(FrameSeconds * Stopwatch.Frequency);
long nextFrame = Stopwatch.GetTimestamp();
int reJoinAttempts = 0;
long nextReJoinRetryTicks = 0;

while (!cts.IsCancellationRequested &&
       client.State is ClientConnectionState.Connected or ClientConnectionState.Reconnecting)
{
    pump.Pump();
    state.AdvanceClock(FrameSeconds);

    DunePeer<ClientState>? activePeer = client.Peer;
    if (activePeer is not null && activePeer.IsConnected)
    {
        if (!ReferenceEquals(activePeer, joinedPeer))
        {
            long now = Stopwatch.GetTimestamp();
            if (now >= nextReJoinRetryTicks)
            {
                JoinOutcome reJoin = await TryJoinAsync(client, pump, name, cts.Token);
                if (cts.IsCancellationRequested)
                {
                    break;
                }

                if (reJoin.Response is not null)
                {
                    state.ApplyJoin(reJoin.Response.Value);
                    joinedPeer = activePeer;
                    reJoinAttempts = 0;
                    nextReJoinRetryTicks = 0;
                    Console.WriteLine($"Reconnected and re-joined as Player #{state.MyPlayerId}!");
                }
                else if (reJoin.ExplicitlyRejected)
                {
                    Console.Error.WriteLine("Re-join explicitly rejected by server; stopping.");
                    break;
                }
                else
                {
                    reJoinAttempts++;
                    if (reJoinAttempts >= MaxReJoinAttempts)
                    {
                        Console.Error.WriteLine($"Failed to re-join after {MaxReJoinAttempts} attempts; stopping.");
                        break;
                    }

                    double backoffSeconds = Math.Min(2.0, 0.25 * reJoinAttempts);
                    nextReJoinRetryTicks = Stopwatch.GetTimestamp() + (long)(backoffSeconds * Stopwatch.Frequency);
                }
            }
        }
        else
        {
            reJoinAttempts = 0;
            nextReJoinRetryTicks = 0;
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

static async Task<JoinOutcome> TryJoinAsync(
    DuneClient<ClientState> client,
    ManualPumpDispatcher<ClientState> pump,
    string playerName,
    CancellationToken ct)
{
    ValueTask<CorrelationResult<JoinResponse>> joinTask = client.SendRequestAsync<JoinRequest, JoinResponse>(
        new JoinRequest { Name = playerName },
        TimeSpan.FromSeconds(5),
        ct);

    while (!joinTask.IsCompleted)
    {
        pump.Pump();
        try
        {
            await Task.Delay(5, ct);
        }
        catch (OperationCanceledException)
        {
            return new JoinOutcome(null, ExplicitlyRejected: false);
        }
    }

    CorrelationResult<JoinResponse> joinRes;
    try
    {
        joinRes = await joinTask;
    }
    catch (OperationCanceledException)
    {
        return new JoinOutcome(null, ExplicitlyRejected: false);
    }

    if (!joinRes.IsSuccess)
    {
        return new JoinOutcome(null, ExplicitlyRejected: false);
    }

    return joinRes.Response.Accepted
        ? new JoinOutcome(joinRes.Response, ExplicitlyRejected: false)
        : new JoinOutcome(null, ExplicitlyRejected: true);
}

static bool TryGetStringArg(string[] args, string name, string fallback, out string result)
{
    result = fallback;
    for (int i = 0; i < args.Length; i++)
    {
        if (!string.Equals(args[i], name, StringComparison.OrdinalIgnoreCase))
        {
            continue;
        }

        if (i + 1 >= args.Length)
        {
            Console.Error.WriteLine($"Missing value for {name}.");
            return false;
        }

        result = args[i + 1];
        return true;
    }

    return true;
}

static bool TryGetIntArg(string[] args, string name, int fallback, int min, int max, out int result)
{
    result = fallback;
    for (int i = 0; i < args.Length; i++)
    {
        if (!string.Equals(args[i], name, StringComparison.OrdinalIgnoreCase))
        {
            continue;
        }

        if (i + 1 >= args.Length)
        {
            Console.Error.WriteLine($"Missing value for {name}.");
            return false;
        }

        if (!int.TryParse(args[i + 1], out int value) || value < min || value > max)
        {
            Console.Error.WriteLine($"Invalid {name} value '{args[i + 1]}': must be an integer in [{min}, {max}].");
            return false;
        }

        result = value;
        return true;
    }

    return true;
}

readonly record struct JoinOutcome(JoinResponse? Response, bool ExplicitlyRejected);
