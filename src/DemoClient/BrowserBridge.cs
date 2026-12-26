using System.Globalization;
using System.Net;
using System.Net.WebSockets;
using System.Text;
using System.Text.Json;
using DemoShared;

namespace DemoClient;

/// <summary>
/// Tiny zero-dependency localhost HTTP + WebSocket bridge connecting the real <c>DuneClient</c>
/// UDP connection to the lightweight HTML5 Canvas viewer in <c>web/index.html</c>.
/// </summary>
public sealed class BrowserBridge : IAsyncDisposable
{
    private const int MaxIncomingMessageBytes = 4_096;

    private readonly HttpListener _listener = new();
    private readonly byte[] _htmlBytes;
    private readonly ClientState _state;
    private readonly string _allowedOriginLoopback;
    private readonly string _allowedOriginLocalhost;
    private readonly CancellationTokenSource _cts = new();
    private readonly HashSet<Task> _wsTasks = [];
    private readonly Lock _socketLock = new();

    private Task? _acceptTask;
    private SocketSession? _activeSession;
    private ClientState.InitConfig? _cachedInitConfig;
    private byte[]? _cachedInitPayload;
    private int _disposed;

    public BrowserBridge(int webPort, ClientState state)
    {
        if (webPort is < 1 or > 65_535)
        {
            throw new ArgumentOutOfRangeException(nameof(webPort), webPort, "Web port must be between 1 and 65535.");
        }

        _state = state;
        string htmlPath = Path.Combine(AppContext.BaseDirectory, "web", "index.html");
        _htmlBytes = File.ReadAllBytes(htmlPath);
        _allowedOriginLoopback = $"http://127.0.0.1:{webPort}";
        _allowedOriginLocalhost = $"http://localhost:{webPort}";
        Url = $"{_allowedOriginLoopback}/";
        _listener.Prefixes.Add(Url);
    }

    public string Url { get; }

    public void Start()
    {
        _listener.Start();
        _acceptTask = Task.Run(AcceptLoopAsync);
    }

    public async Task PushSnapshotAsync()
    {
        SocketSession? session;
        using (_socketLock.EnterScope())
        {
            session = _activeSession;
        }

        if (session is null || session.Socket.State != WebSocketState.Open || !_state.Joined)
        {
            return;
        }

        ClientState.InitConfig? initConfig = _state.CurrentInitConfig;
        if (initConfig is null)
        {
            return;
        }

        byte[] statePayload = BuildStateJson(_state);
        try
        {
            await session.SendLock.WaitAsync(_cts.Token).ConfigureAwait(false);
            try
            {
                if (session.Socket.State != WebSocketState.Open)
                {
                    return;
                }

                if (!ReferenceEquals(session.LastSentInit, initConfig))
                {
                    byte[] initBytes = GetOrBuildInitPayload(initConfig);
                    await session.Socket.SendAsync(initBytes, WebSocketMessageType.Text, endOfMessage: true, _cts.Token).ConfigureAwait(false);
                    session.LastSentInit = initConfig;
                }

                await session.Socket.SendAsync(statePayload, WebSocketMessageType.Text, endOfMessage: true, _cts.Token).ConfigureAwait(false);
            }
            finally
            {
                session.SendLock.Release();
            }
        }
        catch (Exception ex) when (ex is WebSocketException or ObjectDisposedException or OperationCanceledException)
        {
        }
    }

    public async ValueTask DisposeAsync()
    {
        if (Interlocked.Exchange(ref _disposed, 1) != 0)
        {
            return;
        }

        await _cts.CancelAsync().ConfigureAwait(false);
        try
        {
            _listener.Stop();
            _listener.Close();
        }
        catch (HttpListenerException)
        {
        }
        catch (ObjectDisposedException)
        {
        }

        SocketSession? session;
        Task[] pendingTasks;
        using (_socketLock.EnterScope())
        {
            session = _activeSession;
            _activeSession = null;
            pendingTasks = [.. _wsTasks];
        }

        session?.Socket.Abort();

        if (_acceptTask is not null)
        {
            await _acceptTask.ConfigureAwait(false);
        }

        if (pendingTasks.Length > 0)
        {
            await Task.WhenAll(pendingTasks).ConfigureAwait(false);
        }

        _cts.Dispose();
    }

    private async Task AcceptLoopAsync()
    {
        while (!_cts.IsCancellationRequested)
        {
            HttpListenerContext ctx;
            try
            {
                ctx = await _listener.GetContextAsync().ConfigureAwait(false);
            }
            catch (HttpListenerException)
            {
                return;
            }
            catch (ObjectDisposedException)
            {
                return;
            }

            string path = ctx.Request.Url?.AbsolutePath ?? "/";
            if (string.Equals(path, "/ws", StringComparison.Ordinal))
            {
                if (!ctx.Request.IsWebSocketRequest)
                {
                    await SendStatusAsync(ctx.Response, HttpStatusCode.BadRequest).ConfigureAwait(false);
                    continue;
                }

                if (!IsAllowedOrigin(ctx.Request))
                {
                    await SendStatusAsync(ctx.Response, HttpStatusCode.Forbidden).ConfigureAwait(false);
                    continue;
                }

                TrackWebSocketTask(ctx);
                continue;
            }

            if (!string.Equals(path, "/", StringComparison.Ordinal))
            {
                await SendStatusAsync(ctx.Response, HttpStatusCode.NotFound).ConfigureAwait(false);
                continue;
            }

            bool isGet = string.Equals(ctx.Request.HttpMethod, "GET", StringComparison.OrdinalIgnoreCase);
            bool isHead = string.Equals(ctx.Request.HttpMethod, "HEAD", StringComparison.OrdinalIgnoreCase);
            if (!isGet && !isHead)
            {
                ctx.Response.Headers["Allow"] = "GET, HEAD";
                await SendStatusAsync(ctx.Response, HttpStatusCode.MethodNotAllowed).ConfigureAwait(false);
                continue;
            }

            try
            {
                ctx.Response.StatusCode = (int)HttpStatusCode.OK;
                ctx.Response.ContentType = "text/html; charset=utf-8";
                ctx.Response.ContentLength64 = _htmlBytes.Length;
                if (isGet)
                {
                    await ctx.Response.OutputStream.WriteAsync(_htmlBytes, _cts.Token).ConfigureAwait(false);
                }

                ctx.Response.Close();
            }
            catch (HttpListenerException) { }
            catch (IOException) { }
            catch (OperationCanceledException) { return; }
            catch (ObjectDisposedException) { return; }
        }
    }

    private bool IsAllowedOrigin(HttpListenerRequest request)
    {
        string? origin = request.Headers["Origin"];
        if (string.IsNullOrEmpty(origin))
        {
            return true;
        }

        return string.Equals(origin, _allowedOriginLoopback, StringComparison.OrdinalIgnoreCase) ||
               string.Equals(origin, _allowedOriginLocalhost, StringComparison.OrdinalIgnoreCase);
    }

    private static ValueTask SendStatusAsync(HttpListenerResponse response, HttpStatusCode status)
    {
        try
        {
            response.StatusCode = (int)status;
            response.ContentLength64 = 0;
            response.Close();
        }
        catch (HttpListenerException) { }
        catch (IOException) { }
        catch (ObjectDisposedException) { }

        return ValueTask.CompletedTask;
    }

    private void TrackWebSocketTask(HttpListenerContext ctx)
    {
        using (_socketLock.EnterScope())
        {
            if (_disposed != 0)
            {
                ctx.Response.Abort();
                return;
            }

            Task? task = null;
            task = Task.Run(async () =>
            {
                try
                {
                    await HandleWebSocketAsync(ctx).ConfigureAwait(false);
                }
                finally
                {
                    using (_socketLock.EnterScope())
                    {
                        if (task is not null)
                        {
                            _wsTasks.Remove(task);
                        }
                    }
                }
            });
            _wsTasks.Add(task);
        }
    }

    private async Task HandleWebSocketAsync(HttpListenerContext ctx)
    {
        WebSocket? ws = null;
        SocketSession? session = null;

        try
        {
            HttpListenerWebSocketContext wsCtx = await ctx.AcceptWebSocketAsync(null).ConfigureAwait(false);
            ws = wsCtx.WebSocket;
            session = new SocketSession(ws);

            ClientState.InitConfig? initConfig = _state.CurrentInitConfig;
            if (initConfig is not null)
            {
                byte[] initBytes = GetOrBuildInitPayload(initConfig);
                await session.SendLock.WaitAsync(_cts.Token).ConfigureAwait(false);
                try
                {
                    if (ws.State == WebSocketState.Open)
                    {
                        await ws.SendAsync(initBytes, WebSocketMessageType.Text, endOfMessage: true, _cts.Token).ConfigureAwait(false);
                        session.LastSentInit = initConfig;
                    }
                }
                finally
                {
                    session.SendLock.Release();
                }
            }

            SocketSession? previous;
            using (_socketLock.EnterScope())
            {
                if (_disposed != 0)
                {
                    return;
                }

                previous = _activeSession;
                _activeSession = session;
            }

            previous?.Socket.Abort();

            byte[] recvBuf = new byte[1_024];
            using var messageBuf = new MemoryStream(1_024);

            while (ws.State == WebSocketState.Open && !_cts.IsCancellationRequested)
            {
                WebSocketReceiveResult result = await ws.ReceiveAsync(recvBuf, _cts.Token).ConfigureAwait(false);
                if (result.MessageType == WebSocketMessageType.Close)
                {
                    break;
                }

                if (result.MessageType != WebSocketMessageType.Text)
                {
                    messageBuf.SetLength(0);
                    continue;
                }

                if (messageBuf.Length + result.Count > MaxIncomingMessageBytes)
                {
                    try
                    {
                        await session.SendLock.WaitAsync(_cts.Token).ConfigureAwait(false);
                        try
                        {
                            if (ws.State == WebSocketState.Open)
                            {
                                await ws.CloseAsync(
                                    WebSocketCloseStatus.MessageTooBig,
                                    "Message exceeds 4 KiB limit.",
                                    _cts.Token).ConfigureAwait(false);
                            }
                        }
                        finally
                        {
                            session.SendLock.Release();
                        }
                    }
                    catch (Exception ex) when (ex is WebSocketException or ObjectDisposedException or OperationCanceledException)
                    {
                    }

                    break;
                }

                messageBuf.Write(recvBuf, 0, result.Count);
                if (result.EndOfMessage)
                {
                    ApplyBrowserInput(messageBuf.GetBuffer().AsSpan(0, (int)messageBuf.Length));
                    messageBuf.SetLength(0);
                }
            }
        }
        catch (Exception ex) when (ex is HttpListenerException or WebSocketException or IOException or ObjectDisposedException or OperationCanceledException)
        {
            if (ws is null)
            {
                try
                {
                    ctx.Response.Abort();
                }
                catch (ObjectDisposedException)
                {
                }
            }
        }
        finally
        {
            if (session is not null)
            {
                using (_socketLock.EnterScope())
                {
                    if (ReferenceEquals(_activeSession, session))
                    {
                        _activeSession = null;
                    }
                }
            }

            ws?.Dispose();
        }
    }

    private byte[] GetOrBuildInitPayload(ClientState.InitConfig initConfig)
    {
        using (_socketLock.EnterScope())
        {
            if (!ReferenceEquals(_cachedInitConfig, initConfig) || _cachedInitPayload is null)
            {
                _cachedInitConfig = initConfig;
                _cachedInitPayload = BuildInitJson(initConfig);
            }

            return _cachedInitPayload;
        }
    }

    private void ApplyBrowserInput(ReadOnlySpan<byte> utf8Json)
    {
        try
        {
            using JsonDocument doc = JsonDocument.Parse(utf8Json.ToArray());
            JsonElement root = doc.RootElement;
            if (root.ValueKind != JsonValueKind.Object)
            {
                return;
            }

            sbyte mx = root.TryGetProperty("mx", out JsonElement mxEl) && mxEl.TryGetInt32(out int mxInt) ? (sbyte)Math.Clamp(mxInt, -1, 1) : (sbyte)0;
            sbyte my = root.TryGetProperty("my", out JsonElement myEl) && myEl.TryGetInt32(out int myInt) ? (sbyte)Math.Clamp(myInt, -1, 1) : (sbyte)0;
            float aim = root.TryGetProperty("aim", out JsonElement aimEl) && aimEl.TryGetSingle(out float aimVal) && float.IsFinite(aimVal) ? aimVal : 0f;
            bool fire = root.TryGetProperty("fire", out JsonElement fireEl) && fireEl.ValueKind == JsonValueKind.True;
            bool reload = root.TryGetProperty("reload", out JsonElement relEl) && relEl.ValueKind == JsonValueKind.True;
            _state.SetBrowserInput(mx, my, aim, fire, reload);
        }
        catch (JsonException)
        {
        }
    }

    private static byte[] BuildInitJson(ClientState.InitConfig initConfig)
    {
        WorldMap map = initConfig.Map;
        var walls = new List<int[]>(2048);

        // Merge contiguous horizontal solid tiles into rects so JSON payload stays tiny.
        for (int ty = 0; ty < map.TilesPerSide; ty++)
        {
            int runStart = -1;
            for (int tx = 0; tx <= map.TilesPerSide; tx++)
            {
                bool solid = tx < map.TilesPerSide && map.IsSolidTile(tx, ty);
                if (solid && runStart < 0)
                {
                    runStart = tx;
                }
                else if (!solid && runStart >= 0)
                {
                    walls.Add([runStart, ty, tx - runStart, 1]);
                    runStart = -1;
                }
            }
        }

        return JsonSerializer.SerializeToUtf8Bytes(new
        {
            type = "init",
            mapSeed = map.Seed,
            tileSize = map.TileSize,
            tilesPerSide = map.TilesPerSide,
            worldSize = map.WorldSize,
            aoiRadius = FiniteOrZero(initConfig.AoiRadius),
            maxHp = initConfig.MaxHp,
            maxAmmo = initConfig.MaxAmmo,
            walls,
        });
    }

    private static byte[] BuildStateJson(ClientState state)
    {
        var sb = new StringBuilder(1_024);
        sb.Append("{\"type\":\"state\",\"me\":{\"id\":");
        sb.Append(state.MyPlayerId);
        sb.Append(",\"x\":").Append(FiniteOrZero(state.MyX).ToString("F1", CultureInfo.InvariantCulture));
        sb.Append(",\"y\":").Append(FiniteOrZero(state.MyY).ToString("F1", CultureInfo.InvariantCulture));
        sb.Append(",\"aim\":").Append(FiniteOrZero(AngleCodec.Dequantize(state.MyAimAngleQ)).ToString("F3", CultureInfo.InvariantCulture));
        sb.Append(",\"hp\":").Append(state.MyHp);
        sb.Append(",\"ammo\":").Append(state.MyAmmo);
        sb.Append(",\"flags\":").Append((byte)state.MyFlags);
        sb.Append(",\"kills\":").Append(state.MyKills);
        sb.Append(",\"deaths\":").Append(state.MyDeaths);
        sb.Append(",\"online\":").Append(state.OnlinePlayers);
        sb.Append(",\"visible\":").Append(state.VisibleCount);
        sb.Append(",\"hit\":").Append(state.IsFlashing(state.MyPlayerId) ? "true" : "false");
        sb.Append("},\"objs\":[");

        bool first = true;
        foreach (ClientState.RemoteObject o in state.Objects.Values)
        {
            if (!first)
            {
                sb.Append(',');
            }

            first = false;
            sb.Append("{\"id\":").Append(o.Id);
            sb.Append(",\"x\":").Append(FiniteOrZero(o.X).ToString("F1", CultureInfo.InvariantCulture));
            sb.Append(",\"y\":").Append(FiniteOrZero(o.Y).ToString("F1", CultureInfo.InvariantCulture));
            sb.Append(",\"aim\":").Append(FiniteOrZero(AngleCodec.Dequantize(o.AimAngleQ)).ToString("F3", CultureInfo.InvariantCulture));
            sb.Append(",\"hp\":").Append(o.Hp);
            sb.Append(",\"flags\":").Append((byte)o.Flags);
            sb.Append(",\"hit\":").Append(state.IsFlashing(o.Id) ? "true" : "false");
            sb.Append(",\"name\":\"").Append(EscapeJson(o.Name)).Append("\"}");
        }

        sb.Append("],\"tracers\":[");
        first = true;
        foreach (ClientState.TracerVisual t in state.ActiveTracers)
        {
            if (!first)
            {
                sb.Append(',');
            }

            first = false;
            sb.Append('[');
            sb.Append(FiniteOrZero(t.FromX).ToString("F1", CultureInfo.InvariantCulture)).Append(',');
            sb.Append(FiniteOrZero(t.FromY).ToString("F1", CultureInfo.InvariantCulture)).Append(',');
            sb.Append(FiniteOrZero(t.ToX).ToString("F1", CultureInfo.InvariantCulture)).Append(',');
            sb.Append(FiniteOrZero(t.ToY).ToString("F1", CultureInfo.InvariantCulture)).Append(',');
            sb.Append((byte)t.HitKind).Append(']');
        }

        sb.Append("]}");
        return Encoding.UTF8.GetBytes(sb.ToString());
    }

    private static float FiniteOrZero(float value) => float.IsFinite(value) ? value : 0f;

    public static string EscapeJson(string s) => JsonEncodedText.Encode(s).ToString();

    private sealed class SocketSession(WebSocket socket)
    {
        public WebSocket Socket { get; } = socket;
        public SemaphoreSlim SendLock { get; } = new(1, 1);
        public ClientState.InitConfig? LastSentInit { get; set; }
    }
}
