using System.Globalization;
using System.Net;
using System.Net.WebSockets;
using System.Text;
using System.Text.Json;
using DemoShared;

namespace DemoClient;

/// <summary>
/// Tiny zero-dependency localhost HTTP + WebSocket bridge connecting the real <c>DuneClient</c>
/// TCP connection to the lightweight HTML5 Canvas viewer in <c>web/index.html</c>.
/// </summary>
public sealed class BrowserBridge : IAsyncDisposable
{
    private const int MaxInboundMessageBytes = 4 * 1_024;

    private readonly HttpListener _listener = new();
    private readonly byte[] _htmlBytes;
    private readonly ClientState _state;
    private readonly HashSet<string> _allowedOrigins;
    private readonly CancellationTokenSource _cts = new();
    private readonly Lock _socketLock = new();
    private readonly Lock _wsTasksLock = new();
    private readonly List<Task> _wsTasks = [];

    private Task? _acceptTask;
    private SocketSession? _activeSession;
    private ClientState.InitConfig? _cachedInitConfig;
    private byte[]? _cachedInitPayload;
    private int _disposed;

    public BrowserBridge(int webPort, ClientState state)
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(webPort, 1);
        ArgumentOutOfRangeException.ThrowIfGreaterThan(webPort, 65_535);

        _state = state;
        string htmlPath = Path.Combine(AppContext.BaseDirectory, "web", "index.html");
        _htmlBytes = File.ReadAllBytes(htmlPath);
        Url = $"http://127.0.0.1:{webPort}/";
        _allowedOrigins = new HashSet<string>(StringComparer.OrdinalIgnoreCase)
        {
            $"http://127.0.0.1:{webPort}",
            $"http://localhost:{webPort}",
        };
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
        if (Volatile.Read(ref _disposed) != 0 || !_state.Joined)
        {
            return;
        }

        SocketSession? session = AcquireActiveSession();
        if (session is null)
        {
            return;
        }

        try
        {
            if (session.Socket.State != WebSocketState.Open)
            {
                return;
            }

            CancellationToken ct = _cts.Token;
            await EnsureInitSentAsync(session, ct).ConfigureAwait(false);

            byte[] payload = BuildStateJson(_state);
            await SendTextAsync(session, payload, ct).ConfigureAwait(false);
        }
        catch (WebSocketException)
        {
        }
        catch (ObjectDisposedException)
        {
        }
        catch (OperationCanceledException)
        {
        }
        finally
        {
            session.ReleaseRef();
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
        using (_socketLock.EnterScope())
        {
            session = _activeSession;
            _activeSession = null;
        }

        session?.Socket.Dispose();

        if (_acceptTask is not null)
        {
            await _acceptTask.ConfigureAwait(false);
        }

        Task[] pendingWsTasks;
        using (_wsTasksLock.EnterScope())
        {
            pendingWsTasks = [.. _wsTasks];
            _wsTasks.Clear();
        }

        if (pendingWsTasks.Length > 0)
        {
            await Task.WhenAll(pendingWsTasks).ConfigureAwait(false);
        }

        _cts.Dispose();
    }

    private SocketSession? AcquireActiveSession()
    {
        using (_socketLock.EnterScope())
        {
            if (_activeSession is not null && _activeSession.TryAddRef())
            {
                return _activeSession;
            }

            return null;
        }
    }

    private void TrackWebSocketTask(Task wsTask)
    {
        using (_wsTasksLock.EnterScope())
        {
            for (int i = _wsTasks.Count - 1; i >= 0; i--)
            {
                if (_wsTasks[i].IsCompleted)
                {
                    _wsTasks.RemoveAt(i);
                }
            }

            _wsTasks.Add(wsTask);
        }
    }

    private bool IsAllowedOrigin(string? origin)
    {
        if (string.IsNullOrWhiteSpace(origin))
        {
            return true;
        }

        return _allowedOrigins.Contains(origin.Trim());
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

            string? path = ctx.Request.Url?.AbsolutePath;
            if (string.Equals(path, "/ws", StringComparison.Ordinal) && ctx.Request.IsWebSocketRequest)
            {
                if (!IsAllowedOrigin(ctx.Request.Headers["Origin"]))
                {
                    await SendStatusAsync(ctx.Response, HttpStatusCode.Forbidden).ConfigureAwait(false);
                    continue;
                }

                Task wsTask = Task.Run(() => HandleWebSocketAsync(ctx));
                TrackWebSocketTask(wsTask);
            }
            else
            {
                await HandleStaticRequestAsync(ctx, path).ConfigureAwait(false);
            }
        }
    }

    private async Task HandleStaticRequestAsync(HttpListenerContext ctx, string? path)
    {
        try
        {
            if (!string.Equals(path, "/", StringComparison.Ordinal))
            {
                await SendStatusAsync(ctx.Response, HttpStatusCode.NotFound).ConfigureAwait(false);
                return;
            }

            string method = ctx.Request.HttpMethod;
            bool isGet = string.Equals(method, "GET", StringComparison.OrdinalIgnoreCase);
            bool isHead = string.Equals(method, "HEAD", StringComparison.OrdinalIgnoreCase);

            if (!isGet && !isHead)
            {
                ctx.Response.AddHeader("Allow", "GET, HEAD");
                await SendStatusAsync(ctx.Response, HttpStatusCode.MethodNotAllowed).ConfigureAwait(false);
                return;
            }

            ctx.Response.StatusCode = (int)HttpStatusCode.OK;
            ctx.Response.ContentType = "text/html; charset=utf-8";
            ctx.Response.ContentLength64 = _htmlBytes.Length;
            if (isGet)
            {
                await ctx.Response.OutputStream.WriteAsync(_htmlBytes, _cts.Token).ConfigureAwait(false);
            }

            ctx.Response.OutputStream.Close();
        }
        catch (HttpListenerException) { }
        catch (IOException) { }
        catch (ProtocolViolationException) { }
        catch (OperationCanceledException) { }
        catch (ObjectDisposedException) { }
    }

    private static async Task SendStatusAsync(HttpListenerResponse response, HttpStatusCode statusCode)
    {
        try
        {
            response.StatusCode = (int)statusCode;
            response.ContentLength64 = 0;
            response.OutputStream.Close();
        }
        catch (HttpListenerException) { }
        catch (IOException) { }
        catch (ObjectDisposedException) { }
        await Task.CompletedTask.ConfigureAwait(false);
    }

    private async Task HandleWebSocketAsync(HttpListenerContext ctx)
    {
        SocketSession? session = null;
        try
        {
            HttpListenerWebSocketContext wsCtx = await ctx.AcceptWebSocketAsync(null).ConfigureAwait(false);
            WebSocket ws = wsCtx.WebSocket;
            session = new SocketSession(ws);

            SocketSession? previous;
            using (_socketLock.EnterScope())
            {
                previous = _activeSession;
                _activeSession = session;
            }

            previous?.Socket.Dispose();

            CancellationToken ct = _cts.Token;
            if (ct.IsCancellationRequested)
            {
                return;
            }

            await EnsureInitSentAsync(session, ct).ConfigureAwait(false);

            byte[] recvBuf = new byte[1_024];
            byte[] msgBuf = new byte[MaxInboundMessageBytes];
            int msgLen = 0;
            bool inTextMessage = false;

            while (ws.State == WebSocketState.Open && !ct.IsCancellationRequested)
            {
                WebSocketReceiveResult result = await ws.ReceiveAsync(recvBuf, ct).ConfigureAwait(false);
                if (result.MessageType == WebSocketMessageType.Close)
                {
                    break;
                }

                if (result.MessageType != WebSocketMessageType.Text)
                {
                    msgLen = 0;
                    inTextMessage = false;
                    continue;
                }

                inTextMessage = true;
                if (msgLen + result.Count > MaxInboundMessageBytes)
                {
                    await TryCloseSocketAsync(session, WebSocketCloseStatus.MessageTooBig, "Message exceeds 4 KiB limit.").ConfigureAwait(false);
                    break;
                }

                Buffer.BlockCopy(recvBuf, 0, msgBuf, msgLen, result.Count);
                msgLen += result.Count;

                if (result.EndOfMessage && inTextMessage)
                {
                    ApplyBrowserInput(msgBuf.AsSpan(0, msgLen));
                    msgLen = 0;
                    inTextMessage = false;
                }
            }
        }
        catch (HttpListenerException)
        {
        }
        catch (WebSocketException)
        {
        }
        catch (IOException)
        {
        }
        catch (ObjectDisposedException)
        {
        }
        catch (OperationCanceledException)
        {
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

                session.ReleaseRef();
            }
        }
    }

    private async Task EnsureInitSentAsync(SocketSession session, CancellationToken ct)
    {
        ClientState.InitConfig? currentInit = _state.CurrentInit;
        if (currentInit is null || ReferenceEquals(Volatile.Read(ref session.LastSentInit), currentInit))
        {
            return;
        }

        byte[] initBytes;
        using (_socketLock.EnterScope())
        {
            if (!ReferenceEquals(_cachedInitConfig, currentInit) || _cachedInitPayload is null)
            {
                _cachedInitConfig = currentInit;
                _cachedInitPayload = BuildInitJson(currentInit);
            }

            initBytes = _cachedInitPayload;
        }

        await session.SendLock.WaitAsync(ct).ConfigureAwait(false);
        try
        {
            if (session.Socket.State != WebSocketState.Open || ReferenceEquals(session.LastSentInit, currentInit))
            {
                return;
            }

            await session.Socket.SendAsync(initBytes, WebSocketMessageType.Text, endOfMessage: true, ct).ConfigureAwait(false);
            Volatile.Write(ref session.LastSentInit, currentInit);
        }
        finally
        {
            session.SendLock.Release();
        }
    }

    private static async Task SendTextAsync(SocketSession session, byte[] payload, CancellationToken ct)
    {
        await session.SendLock.WaitAsync(ct).ConfigureAwait(false);
        try
        {
            if (session.Socket.State != WebSocketState.Open)
            {
                return;
            }

            await session.Socket.SendAsync(payload, WebSocketMessageType.Text, endOfMessage: true, ct).ConfigureAwait(false);
        }
        finally
        {
            session.SendLock.Release();
        }
    }

    private static async Task TryCloseSocketAsync(SocketSession session, WebSocketCloseStatus status, string description)
    {
        using var closeCts = new CancellationTokenSource(TimeSpan.FromSeconds(2));
        try
        {
            await session.SendLock.WaitAsync(closeCts.Token).ConfigureAwait(false);
            try
            {
                if (session.Socket.State is WebSocketState.Open or WebSocketState.CloseReceived)
                {
                    await session.Socket.CloseOutputAsync(status, description, closeCts.Token).ConfigureAwait(false);
                }
            }
            finally
            {
                session.SendLock.Release();
            }
        }
        catch (WebSocketException)
        {
        }
        catch (ObjectDisposedException)
        {
        }
        catch (OperationCanceledException)
        {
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

    private static byte[] BuildInitJson(ClientState.InitConfig init)
    {
        WorldMap map = init.Map;
        var walls = new List<int[]>(2_048);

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
            aoiRadius = float.IsFinite(init.AoiRadius) ? init.AoiRadius : GameConstants.AoiRadius,
            maxHp = init.MaxHp,
            maxAmmo = init.MaxAmmo,
            walls,
        });
    }

    private static byte[] BuildStateJson(ClientState state)
    {
        var sb = new StringBuilder(1_024);
        sb.Append("{\"type\":\"state\",\"me\":{\"id\":");
        sb.Append(state.MyPlayerId);
        sb.Append(",\"x\":").Append(FormatFinite(state.MyX, "F1"));
        sb.Append(",\"y\":").Append(FormatFinite(state.MyY, "F1"));
        sb.Append(",\"aim\":").Append(FormatFinite(AngleCodec.Dequantize(state.MyAimAngleQ), "F3"));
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
            sb.Append(",\"x\":").Append(FormatFinite(o.X, "F1"));
            sb.Append(",\"y\":").Append(FormatFinite(o.Y, "F1"));
            sb.Append(",\"aim\":").Append(FormatFinite(AngleCodec.Dequantize(o.AimAngleQ), "F3"));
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
            sb.Append(FormatFinite(t.FromX, "F1")).Append(',');
            sb.Append(FormatFinite(t.FromY, "F1")).Append(',');
            sb.Append(FormatFinite(t.ToX, "F1")).Append(',');
            sb.Append(FormatFinite(t.ToY, "F1")).Append(',');
            sb.Append((byte)t.HitKind).Append(']');
        }

        sb.Append("]}");
        return Encoding.UTF8.GetBytes(sb.ToString());
    }

    private static string FormatFinite(float value, string format) =>
        (float.IsFinite(value) ? value : 0f).ToString(format, CultureInfo.InvariantCulture);

    public static string EscapeJson(string s) => JsonEncodedText.Encode(s).ToString();

    private sealed class SocketSession(WebSocket socket) : IDisposable
    {
        private int _refs = 1;
        private int _lockDisposed;

        public WebSocket Socket { get; } = socket;
        public SemaphoreSlim SendLock { get; } = new(1, 1);
        public ClientState.InitConfig? LastSentInit;

        public bool TryAddRef()
        {
            while (true)
            {
                int current = Volatile.Read(ref _refs);
                if (current <= 0)
                {
                    return false;
                }

                if (Interlocked.CompareExchange(ref _refs, current + 1, current) == current)
                {
                    return true;
                }
            }
        }

        public void ReleaseRef()
        {
            if (Interlocked.Decrement(ref _refs) == 0)
            {
                Dispose();
            }
        }

        public void Dispose()
        {
            Socket.Dispose();
            if (Interlocked.Exchange(ref _lockDisposed, 1) == 0)
            {
                SendLock.Dispose();
            }
        }
    }
}
