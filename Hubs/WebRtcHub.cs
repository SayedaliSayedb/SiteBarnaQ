using Microsoft.AspNetCore.SignalR;
using SiteBarnaQ.Services;
using System.Text.RegularExpressions;

namespace SiteBarnaQ.Hubs
{
    public class WebRtcHub : Hub
    {
        private readonly IConnectionManager _connectionManager;
        private readonly IStreamManager _streamManager;
        private readonly IMetricsService _metricsService;
        private readonly ILogger<WebRtcHub> _logger;

        public WebRtcHub(
            IConnectionManager connectionManager,
            IStreamManager streamManager,
            IMetricsService metricsService,
            ILogger<WebRtcHub> logger)
        {
            _connectionManager = connectionManager;
            _streamManager = streamManager;
            _metricsService = metricsService;
            _logger = logger;
        }

        public override async Task OnConnectedAsync()
        {
            var connectionId = Context.ConnectionId;
            _connectionManager.AddConnection(connectionId);

            _logger.LogInformation("Client connected: {ConnectionId}. Total: {TotalConnections}",
                connectionId, _connectionManager.TotalConnections);

            await base.OnConnectedAsync();
        }

        public override async Task OnDisconnectedAsync(Exception exception)
        {
            var connectionId = Context.ConnectionId;
            _connectionManager.RemoveConnection(connectionId);

            // حذف از تمام استریم‌ها
            await _streamManager.RemoveFromAllStreams(connectionId);

            _logger.LogInformation("Client disconnected: {ConnectionId}. Total: {TotalConnections}",
                connectionId, _connectionManager.TotalConnections);

            await base.OnDisconnectedAsync(exception);
        }

        public async Task<JoinResult> JoinStream(string streamId, ClientInfo clientInfo)
        {
            try
            {
                // بررسی محدودیت کاربران
                if (_connectionManager.TotalConnections > 10000) // ۱۰ کاربر به عنوان buffer
                {
                    return new JoinResult
                    {
                        Success = false,
                        Error = "Server is at capacity. Please try again later."
                    };
                }

                // افزودن کاربر به گروه استریم
                await Groups.AddToGroupAsync(Context.ConnectionId, streamId);

                // ثبت در مدیریت استریم
                await _streamManager.AddToStream(streamId, Context.ConnectionId, clientInfo);

                // اطلاع به سایر کاربران
                await Clients.Group(streamId).SendAsync("UserJoined",
                    new UserJoinedMessage
                    {
                        UserId = Context.ConnectionId,
                        UserName = clientInfo.UserName,
                        IsPublisher = clientInfo.IsPublisher
                    });

                _logger.LogInformation("User {UserId} joined stream {StreamId} as {Role}",
                    Context.ConnectionId, streamId, clientInfo.IsPublisher ? "publisher" : "viewer");

                return new JoinResult
                {
                    Success = true,
                    StreamId = streamId,
                    UserId = Context.ConnectionId
                };
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "Error joining stream {StreamId} for user {UserId}",
                    streamId, Context.ConnectionId);

                return new JoinResult
                {
                    Success = false,
                    Error = ex.Message
                };
            }
        }

        public async Task LeaveStream(string streamId)
        {
            await Groups.RemoveFromGroupAsync(Context.ConnectionId, streamId);
            await _streamManager.RemoveFromStream(streamId, Context.ConnectionId);

            await Clients.Group(streamId).SendAsync("UserLeft",
                new UserLeftMessage
                {
                    UserId = Context.ConnectionId
                });

            _logger.LogInformation("User {UserId} left stream {StreamId}",
                Context.ConnectionId, streamId);
        }

        // ارسال SDP Offer
        public async Task SendOffer(string streamId, string offer)
        {
            try
            {
                await Clients.OthersInGroup(streamId).SendAsync("ReceiveOffer",
                    new OfferMessage
                    {
                        Offer = offer,
                        FromUserId = Context.ConnectionId
                    });

                _logger.LogDebug("Offer sent from {UserId} to stream {StreamId}",
                    Context.ConnectionId, streamId);
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "Error sending offer from {UserId}", Context.ConnectionId);
                throw;
            }
        }

        // ارسال SDP Answer
        public async Task SendAnswer(string streamId, string answer, string toUserId)
        {
            try
            {
                await Clients.Client(toUserId).SendAsync("ReceiveAnswer",
                    new AnswerMessage
                    {
                        Answer = answer,
                        FromUserId = Context.ConnectionId
                    });

                _logger.LogDebug("Answer sent from {FromUserId} to {ToUserId}",
                    Context.ConnectionId, toUserId);
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "Error sending answer from {UserId}", Context.ConnectionId);
                throw;
            }
        }

        // ارسال ICE Candidate
        public async Task SendIceCandidate(string streamId, string candidate, string toUserId)
        {
            try
            {
                await Clients.Client(toUserId).SendAsync("ReceiveIceCandidate",
                    new IceCandidateMessage
                    {
                        Candidate = candidate,
                        FromUserId = Context.ConnectionId
                    });
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "Error sending ICE candidate from {UserId}", Context.ConnectionId);
                throw;
            }
        }

        // ارسال داده‌های رسانه‌ای (برای داده‌های کوچک)
        public async Task SendStreamData(string streamId, byte[] data)
        {
            try
            {
                await Clients.OthersInGroup(streamId).SendAsync("ReceiveStreamData",
                    new StreamDataMessage
                    {
                        Data = data,
                        FromUserId = Context.ConnectionId,
                        Timestamp = DateTime.UtcNow
                    });
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "Error sending stream data from {UserId}", Context.ConnectionId);
                throw;
            }
        }

        // گرفتن لیست کاربران آنلاین در استریم
        public async Task<StreamUsersResult> GetStreamUsers(string streamId)
        {
            var users = await _streamManager.GetStreamUsers(streamId);
            return new StreamUsersResult
            {
                Success = true,
                Users = users
            };
        }
    }

    // مدل‌های داده
    public record ClientInfo
    {
        public string UserName { get; set; } = string.Empty;
        public bool IsPublisher { get; set; }
        public string DeviceInfo { get; set; } = string.Empty;
    }

    public record JoinResult
    {
        public bool Success { get; set; }
        public string StreamId { get; set; } = string.Empty;
        public string UserId { get; set; } = string.Empty;
        public string Error { get; set; } = string.Empty;
    }

    public record UserJoinedMessage
    {
        public string UserId { get; set; } = string.Empty;
        public string UserName { get; set; } = string.Empty;
        public bool IsPublisher { get; set; }
    }

    public record UserLeftMessage
    {
        public string UserId { get; set; } = string.Empty;
    }

    public record OfferMessage
    {
        public string Offer { get; set; } = string.Empty;
        public string FromUserId { get; set; } = string.Empty;
    }

    public record AnswerMessage
    {
        public string Answer { get; set; } = string.Empty;
        public string FromUserId { get; set; } = string.Empty;
    }

    public record IceCandidateMessage
    {
        public string Candidate { get; set; } = string.Empty;
        public string FromUserId { get; set; } = string.Empty;
    }

    public record StreamDataMessage
    {
        public byte[] Data { get; set; } = Array.Empty<byte>();
        public string FromUserId { get; set; } = string.Empty;
        public DateTime Timestamp { get; set; }
    }

    public record StreamUsersResult
    {
        public bool Success { get; set; }
        public List<StreamUser> Users { get; set; } = new();
        public string Error { get; set; } = string.Empty;
    }
}
