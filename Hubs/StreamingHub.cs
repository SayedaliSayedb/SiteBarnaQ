using Microsoft.AspNetCore.SignalR;
using SiteBarnaQ.Services;
using System.Text.RegularExpressions;

namespace SiteBarnaQ.Hubs
{
    public class StreamingHub : Hub
    {
        private readonly IStreamManager _streamManager;
        private readonly IMetricsService _metricsService;
        private readonly ILogger<StreamingHub> _logger;

        public StreamingHub(
            IStreamManager streamManager,
            IMetricsService metricsService,
            ILogger<StreamingHub> logger)
        {
            _streamManager = streamManager;
            _metricsService = metricsService;
            _logger = logger;
        }

        // شروع استریم
        public async Task<StartStreamResult> StartStream(string streamId, StreamInfo streamInfo)
        {
            try
            {
                var success = await _streamManager.CreateStream(streamId, streamInfo);

                if (success)
                {
                    await Groups.AddToGroupAsync(Context.ConnectionId, $"stream-status-{streamId}");

                    _logger.LogInformation("Stream {StreamId} started by {UserId}",
                        streamId, Context.ConnectionId);

                    return new StartStreamResult
                    {
                        Success = true,
                        StreamId = streamId
                    };
                }

                return new StartStreamResult
                {
                    Success = false,
                    Error = "Stream already exists"
                };
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "Error starting stream {StreamId}", streamId);
                return new StartStreamResult
                {
                    Success = false,
                    Error = ex.Message
                };
            }
        }

        // توقف استریم
        public async Task<StopStreamResult> StopStream(string streamId)
        {
            try
            {
                await _streamManager.RemoveStream(streamId);
                await Groups.RemoveFromGroupAsync(Context.ConnectionId, $"stream-status-{streamId}");

                // اطلاع به تمام کاربران
                await Clients.Group($"stream-status-{streamId}").SendAsync("StreamEnded",
                    new StreamEndedMessage
                    {
                        StreamId = streamId,
                        Reason = "Stream ended by publisher"
                    });

                _logger.LogInformation("Stream {StreamId} stopped by {UserId}",
                    streamId, Context.ConnectionId);

                return new StopStreamResult
                {
                    Success = true
                };
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "Error stopping stream {StreamId}", streamId);
                return new StopStreamResult
                {
                    Success = false,
                    Error = ex.Message
                };
            }
        }

        // گرفتن لیست استریم‌های فعال
        public async Task<ActiveStreamsResult> GetActiveStreams()
        {
            var streams = await _streamManager.GetActiveStreams();
            return new ActiveStreamsResult
            {
                Success = true,
                Streams = streams
            };
        }

        // آپدیت وضعیت استریم
        public async Task UpdateStreamStatus(string streamId, StreamStatus status)
        {
            await _streamManager.UpdateStreamStatus(streamId, status);
            await Clients.Group($"stream-status-{streamId}").SendAsync("StreamStatusUpdated",
                new StreamStatusUpdatedMessage
                {
                    StreamId = streamId,
                    Status = status
                });
        }
    }

    // مدل‌های داده
    public record StreamInfo
    {
        public string Title { get; set; } = string.Empty;
        public string Description { get; set; } = string.Empty;
        public string Category { get; set; } = string.Empty;
        public bool IsPublic { get; set; } = true;
        public int MaxViewers { get; set; } = 200;
    }

    public record StreamStatus
    {
        public bool IsLive { get; set; }
        public int ViewerCount { get; set; }
        public decimal Bitrate { get; set; }
        public DateTime LastActivity { get; set; }
    }

    public record StartStreamResult
    {
        public bool Success { get; set; }
        public string StreamId { get; set; } = string.Empty;
        public string Error { get; set; } = string.Empty;
    }

    public record StopStreamResult
    {
        public bool Success { get; set; }
        public string Error { get; set; } = string.Empty;
    }

    public record ActiveStreamsResult
    {
        public bool Success { get; set; }
        public List<ActiveStream> Streams { get; set; } = new();
        public string Error { get; set; } = string.Empty;
    }

    public record StreamEndedMessage
    {
        public string StreamId { get; set; } = string.Empty;
        public string Reason { get; set; } = string.Empty;
    }

    public record StreamStatusUpdatedMessage
    {
        public string StreamId { get; set; } = string.Empty;
        public StreamStatus Status { get; set; } = new();
    }
}
