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
    private readonly HttpListener _listener = new();
    private readonly byte[] _htmlBytes;
    private readonly ClientState _state;
    private readonly CancellationTokenSource _cts = new();
    private Task? _acceptTask;
    private WebSocket? _activeSocket;
    private WorldMap? _cachedInitMap;
    private byte[]? _cachedInitPayload;
    private readonly Lock _socketLock = new();

    public BrowserBridge(int webPort, ClientState state)
    {
        _state = state;
        string htmlPath = Path.Combine(AppContext.BaseDirectory, "web", "index.html");
        _htmlBytes = File.ReadAllBytes(htmlPath);
        Url = $"http://127.0.0.1:{webPort}/";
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
        WebSocket? ws;
        using (_socketLock.EnterScope())
        {
            ws = _activeSocket;
        }

        if (ws is null || ws.State != WebSocketState.Open || !_state.Joined)
        {
            return;
        }

        byte[] payload = BuildStateJson(_state);
        try
        {
            await ws.SendAsync(payload, WebSocketMessageType.Text, endOfMessage: true, _cts.Token).ConfigureAwait(false);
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

    public async ValueTask DisposeAsync()
    {
        await _cts.CancelAsync().ConfigureAwait(false);
        _listener.Stop();
        _listener.Close();

        WebSocket? ws;
        using (_socketLock.EnterScope())
        {
            ws = _activeSocket;
            _activeSocket = null;
        }

        ws?.Dispose();

        if (_acceptTask is not null)
        {
            await _acceptTask.ConfigureAwait(false);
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

            if (ctx.Request.IsWebSocketRequest && ctx.Request.Url?.AbsolutePath == "/ws")
            {
                _ = Task.Run(() => HandleWebSocketAsync(ctx));
            }
            else
            {
                try
                {
                    ctx.Response.ContentType = "text/html; charset=utf-8";
                    ctx.Response.ContentLength64 = _htmlBytes.Length;
                    await ctx.Response.OutputStream.WriteAsync(_htmlBytes, _cts.Token).ConfigureAwait(false);
                    ctx.Response.OutputStream.Close();
                }
                catch (HttpListenerException) { }
                catch (IOException) { }
                catch (OperationCanceledException) { return; }
                catch (ObjectDisposedException) { return; }
            }
        }
    }

    private async Task HandleWebSocketAsync(HttpListenerContext ctx)
    {
        HttpListenerWebSocketContext wsCtx = await ctx.AcceptWebSocketAsync(null).ConfigureAwait(false);
        WebSocket ws = wsCtx.WebSocket;

        using (_socketLock.EnterScope())
        {
            _activeSocket?.Dispose();
            _activeSocket = ws;
        }

        try
        {
            WorldMap? currentMap = _state.Map;
            if (currentMap is not null)
            {
                byte[] initBytes;
                using (_socketLock.EnterScope())
                {
                    if (!ReferenceEquals(_cachedInitMap, currentMap) || _cachedInitPayload is null)
                    {
                        _cachedInitMap = currentMap;
                        _cachedInitPayload = BuildInitJson(_state, currentMap);
                    }

                    initBytes = _cachedInitPayload;
                }

                await ws.SendAsync(initBytes, WebSocketMessageType.Text, endOfMessage: true, _cts.Token).ConfigureAwait(false);
            }

            byte[] recvBuf = new byte[1_024];
            while (ws.State == WebSocketState.Open && !_cts.IsCancellationRequested)
            {
                WebSocketReceiveResult result = await ws.ReceiveAsync(recvBuf, _cts.Token).ConfigureAwait(false);
                if (result.MessageType == WebSocketMessageType.Close)
                {
                    break;
                }

                if (result.MessageType == WebSocketMessageType.Text && result.EndOfMessage)
                {
                    ApplyBrowserInput(recvBuf.AsSpan(0, result.Count));
                }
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
        finally
        {
            using (_socketLock.EnterScope())
            {
                if (ReferenceEquals(_activeSocket, ws))
                {
                    _activeSocket = null;
                }
            }

            ws.Dispose();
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
            bool respawn = root.TryGetProperty("respawn", out JsonElement respEl) && respEl.ValueKind == JsonValueKind.True;
            _state.SetBrowserInput(mx, my, aim, fire, reload, respawn);
        }
        catch (JsonException)
        {
        }
    }

    private static byte[] BuildInitJson(ClientState state, WorldMap map)
    {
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
            aoiRadius = state.AoiRadius,
            maxHp = state.MaxHp,
            maxAmmo = state.MaxAmmo,
            walls,
        });
    }

    private static byte[] BuildStateJson(ClientState state)
    {
        var sb = new StringBuilder(1_024);
        sb.Append("{\"type\":\"state\",\"me\":{\"id\":");
        sb.Append(state.MyPlayerId);
        sb.Append(",\"x\":").Append(state.MyX.ToString("F1", System.Globalization.CultureInfo.InvariantCulture));
        sb.Append(",\"y\":").Append(state.MyY.ToString("F1", System.Globalization.CultureInfo.InvariantCulture));
        sb.Append(",\"aim\":").Append(AngleCodec.Dequantize(state.MyAimAngleQ).ToString("F3", System.Globalization.CultureInfo.InvariantCulture));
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
            sb.Append(",\"x\":").Append(o.X.ToString("F1", System.Globalization.CultureInfo.InvariantCulture));
            sb.Append(",\"y\":").Append(o.Y.ToString("F1", System.Globalization.CultureInfo.InvariantCulture));
            sb.Append(",\"aim\":").Append(AngleCodec.Dequantize(o.AimAngleQ).ToString("F3", System.Globalization.CultureInfo.InvariantCulture));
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
            sb.Append(t.FromX.ToString("F1", System.Globalization.CultureInfo.InvariantCulture)).Append(',');
            sb.Append(t.FromY.ToString("F1", System.Globalization.CultureInfo.InvariantCulture)).Append(',');
            sb.Append(t.ToX.ToString("F1", System.Globalization.CultureInfo.InvariantCulture)).Append(',');
            sb.Append(t.ToY.ToString("F1", System.Globalization.CultureInfo.InvariantCulture)).Append(',');
            sb.Append((byte)t.HitKind).Append(']');
        }

        sb.Append("]}");
        return Encoding.UTF8.GetBytes(sb.ToString());
    }

    public static string EscapeJson(string s) => JsonEncodedText.Encode(s).ToString();
}
