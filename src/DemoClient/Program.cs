using System.Diagnostics;
using System.Net;
using DemoClient;
using DemoShared;
using DuneNetworking;
using DuneNetworkingInfrastructure;
using DuneNetworkingInfrastructure.Correlation;
using DuneNetworkingInfrastructure.Dispatch;

string host = GetStringArg(args, "--host", "127.0.0.1");
int port = GetIntArg(args, "--port", GameConstants.DefaultPort);
int webPort = GetIntArg(args, "--web-port", GameConstants.DefaultWebPort);
string name = GetStringArg(args, "--name", $"Player{Random.Shared.Next(100, 999)}");

var state = new ClientState();
var registry = ClientState.CreateRegistry();
using var pump = new ManualPumpDispatcher<ClientState>();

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
ConnectResult conn = await client.ConnectAsync();
if (!conn.IsSuccess)
{
    Console.Error.WriteLine($"Failed to connect: {conn.SocketError} (TimedOut={conn.TimedOut})");
    return;
}

ValueTask<CorrelationResult<JoinResponse>> joinTask = client.SendRequestAsync<JoinRequest, JoinResponse>(
    new JoinRequest { Name = name },
    TimeSpan.FromSeconds(5));

while (!joinTask.IsCompleted)
{
    pump.Pump();
    await Task.Delay(5);
}

CorrelationResult<JoinResponse> joinRes = await joinTask;
if (!joinRes.IsSuccess || !joinRes.Response.Accepted)
{
    Console.Error.WriteLine($"Join rejected or failed: {joinRes.Failure}");
    return;
}

state.ApplyJoin(joinRes.Response);

await using var bridge = new BrowserBridge(webPort, state);
bridge.Start();
Console.WriteLine($"Joined as Player #{state.MyPlayerId}! Open {bridge.Url} in your browser to play.");

using var cts = new CancellationTokenSource();
Console.CancelKeyPress += (_, e) =>
{
    e.Cancel = true;
    cts.Cancel();
};

const double FrameSeconds = 1.0 / 30.0;
long frameTicks = (long)(FrameSeconds * Stopwatch.Frequency);
long nextFrame = Stopwatch.GetTimestamp();

while (!cts.IsCancellationRequested && client.IsConnected)
{
    pump.Pump();
    state.AdvanceClock(FrameSeconds);

    ActionIntentPacket intent = state.ConsumeNextIntent();
    client.Send(in intent);
    await bridge.PushSnapshotAsync();

    nextFrame += frameTicks;
    long rem = nextFrame - Stopwatch.GetTimestamp();
    if (rem > 0)
    {
        int ms = (int)((rem * 1000) / Stopwatch.Frequency);
        if (ms > 0)
        {
            await Task.Delay(ms, cts.Token).ContinueWith(_ => { }, TaskScheduler.Default);
        }
    }
    else
    {
        nextFrame = Stopwatch.GetTimestamp();
    }
}

await client.DisconnectAsync();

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
