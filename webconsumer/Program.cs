using System.Text.Json;

string? configArg = null;
int port = 7890;
var passthrough = new List<string>();
for (int i = 0; i < args.Length; i++)
{
    if (args[i] == "--config" && i + 1 < args.Length) { configArg = args[++i]; continue; }
    if (args[i] == "--port"   && i + 1 < args.Length) { port = int.Parse(args[++i]); continue; }
    passthrough.Add(args[i]);
}

var builder = WebApplication.CreateBuilder(passthrough.ToArray());
builder.WebHost.UseUrls($"http://localhost:{port}");

builder.Services.AddSingleton(new AppSettings(configArg));
builder.Services.AddSingleton<MessageHub>();
builder.Services.AddHostedService<KafkaConsumerService>();

var app = builder.Build();

var jsonOptions = new JsonSerializerOptions { PropertyNamingPolicy = JsonNamingPolicy.CamelCase };

var html = """
    <!DOCTYPE html>
    <html lang="en">
    <head>
        <meta charset="UTF-8">
        <title>Messenger</title>
        <style>
            * { box-sizing: border-box; margin: 0; padding: 0; }
            body { font-family: monospace; max-width: 800px; margin: 40px auto; padding: 0 20px;
                   background: #1a1a1a; color: #e0e0e0; }
            h1   { color: #4fc3f7; border-bottom: 1px solid #333; padding-bottom: 12px; margin-bottom: 8px; }
            #status { font-size: 0.85em; margin-bottom: 24px; color: #888; }
            #status.connected { color: #81c784; }
            #feed { display: flex; flex-direction: column; gap: 8px; }
            .msg { background: #252525; border-left: 3px solid #4fc3f7;
                   padding: 10px 14px; border-radius: 0 4px 4px 0;
                   animation: fadein 0.3s ease; }
            .ts  { color: #888; font-size: 0.78em; margin-bottom: 4px; }
            @keyframes fadein { from { opacity:0; transform:translateY(-4px); } to { opacity:1; } }
        </style>
    </head>
    <body>
        <h1>Messages</h1>
        <p id="status">Connecting…</p>
        <div id="feed"></div>
        <script>
            const status = document.getElementById('status');
            const feed   = document.getElementById('feed');

            const es = new EventSource('/events');
            es.onopen  = () => { status.textContent = 'Connected'; status.className = 'connected'; };
            es.onerror = () => { status.textContent = 'Disconnected — retrying…'; status.className = ''; };
            es.onmessage = ({ data }) => {
                const { text, date } = JSON.parse(data);
                const div = document.createElement('div');
                div.className = 'msg';
                div.innerHTML = `<div class="ts">${new Date(date).toLocaleString()}</div><div>${esc(text)}</div>`;
                feed.prepend(div);
            };

            function esc(s) {
                return s.replace(/&/g,'&amp;').replace(/</g,'&lt;').replace(/>/g,'&gt;');
            }
        </script>
    </body>
    </html>
    """;

app.MapGet("/", () => Results.Content(html, "text/html"));

app.MapGet("/events", async (MessageHub hub, HttpContext ctx, CancellationToken ct) =>
{
    ctx.Response.ContentType = "text/event-stream; charset=utf-8";
    ctx.Response.Headers["Cache-Control"] = "no-cache";
    ctx.Response.Headers["X-Accel-Buffering"] = "no";

    var channel = hub.Subscribe();
    try
    {
        await foreach (var msg in channel.Reader.ReadAllAsync(ct))
        {
            await ctx.Response.WriteAsync($"data: {JsonSerializer.Serialize(msg, jsonOptions)}\n\n", ct);
            await ctx.Response.Body.FlushAsync(ct);
        }
    }
    finally
    {
        hub.Unsubscribe(channel);
    }
});

await app.RunAsync();

public record AppSettings(string? ConfigFile);
