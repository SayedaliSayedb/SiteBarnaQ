using SiteBarnaQ.Hubs;
using SiteBarnaQ.Services;

var builder = WebApplication.CreateBuilder(args);
builder.Services.AddSignalR(options =>
{
    options.EnableDetailedErrors = true;
    options.ClientTimeoutInterval = TimeSpan.FromMinutes(2);
    options.KeepAliveInterval = TimeSpan.FromSeconds(15);
    options.MaximumReceiveMessageSize = 1024 * 1024; // 1MB
});

builder.Services.AddSingleton<IConnectionManager, ConnectionManager>();
builder.Services.AddSingleton<IStreamManager, StreamManager>();
builder.Services.AddSingleton<IMetricsService, MetricsService>();
builder.Services.AddControllers();
builder.Services.AddHealthChecks();

// CORS برای Liara
builder.Services.AddCors(options =>
{
    options.AddPolicy("SnapqPolicy", policy =>
    {
        policy.WithOrigins(
                "https://snapq.liara.run",
                "http://localhost:5000",
                "http://localhost:3000"
            )
            .AllowAnyHeader()
            .AllowAnyMethod()
            .AllowCredentials();
    });
});

// Logging
builder.Services.AddLogging(logging =>
{
    logging.AddConsole();
    logging.AddDebug();
    logging.SetMinimumLevel(LogLevel.Information);
});
var app = builder.Build();

app.UseCors("SnapqPolicy");
app.UseRouting();

// مپ کردن endpointها
app.MapHub<WebRtcHub>("/rtc-hub");
app.MapHub<StreamingHub>("/streaming-hub");
app.MapControllers();
app.MapHealthChecks("/health");

app.Run("http://0.0.0.0:5000");
