using SiteBarnaQ.Hubs;
using System.Collections.Concurrent;

namespace SiteBarnaQ.Services
{
    public interface IStreamManager
    {
        Task<bool> CreateStream(string streamId, StreamInfo streamInfo);
        Task RemoveStream(string streamId);
        Task<bool> AddToStream(string streamId, string connectionId, ClientInfo clientInfo);
        Task RemoveFromStream(string streamId, string connectionId);
        Task RemoveFromAllStreams(string connectionId);
        Task<List<StreamUser>> GetStreamUsers(string streamId);
        Task<List<ActiveStream>> GetActiveStreams();
        Task UpdateStreamStatus(string streamId, StreamStatus status);
    }

    public class StreamManager : IStreamManager
    {
        private readonly ConcurrentDictionary<string, Stream> _streams = new();
        private readonly ConcurrentDictionary<string, List<string>> _userStreams = new();
        private readonly ILogger<StreamManager> _logger;

        public StreamManager(ILogger<StreamManager> logger)
        {
            _logger = logger;
        }

        public Task<bool> CreateStream(string streamId, StreamInfo streamInfo)
        {
            try
            {
                var stream = new Stream
                {
                    Id = streamId,
                    Info = streamInfo,
                    CreatedAt = DateTime.UtcNow,
                    Status = new StreamStatus { IsLive = true, LastActivity = DateTime.UtcNow }
                };

                var added = _streams.TryAdd(streamId, stream);

                if (added)
                {
                    _logger.LogInformation("Stream created: {StreamId}", streamId);
                }

                return Task.FromResult(added);
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "Error creating stream {StreamId}", streamId);
                return Task.FromResult(false);
            }
        }

        public Task RemoveStream(string streamId)
        {
            try
            {
                _streams.TryRemove(streamId, out _);
                _logger.LogInformation("Stream removed: {StreamId}", streamId);
                return Task.CompletedTask;
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "Error removing stream {StreamId}", streamId);
                return Task.CompletedTask;
            }
        }

        public Task<bool> AddToStream(string streamId, string connectionId, ClientInfo clientInfo)
        {
            try
            {
                if (!_streams.TryGetValue(streamId, out var stream))
                {
                    return Task.FromResult(false);
                }

                var user = new StreamUser
                {
                    ConnectionId = connectionId,
                    UserInfo = clientInfo,
                    JoinedAt = DateTime.UtcNow
                };

                stream.Users[connectionId] = user;

                // ذخیره‌سازی استریم‌های کاربر
                if (!_userStreams.TryGetValue(connectionId, out var userStreams))
                {
                    userStreams = new List<string>();
                    _userStreams[connectionId] = userStreams;
                }
                userStreams.Add(streamId);

                stream.Status.ViewerCount = stream.Users.Count;
                stream.Status.LastActivity = DateTime.UtcNow;

                _logger.LogDebug("User {UserId} added to stream {StreamId}", connectionId, streamId);

                return Task.FromResult(true);
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "Error adding user {UserId} to stream {StreamId}", connectionId, streamId);
                return Task.FromResult(false);
            }
        }

        public Task RemoveFromStream(string streamId, string connectionId)
        {
            try
            {
                if (_streams.TryGetValue(streamId, out var stream))
                {
                    stream.Users.TryRemove(connectionId, out _);
                    stream.Status.ViewerCount = stream.Users.Count;
                    stream.Status.LastActivity = DateTime.UtcNow;
                }

                if (_userStreams.TryGetValue(connectionId, out var userStreams))
                {
                    userStreams.Remove(streamId);
                    if (userStreams.Count == 0)
                    {
                        _userStreams.TryRemove(connectionId, out _);
                    }
                }

                _logger.LogDebug("User {UserId} removed from stream {StreamId}", connectionId, streamId);

                return Task.CompletedTask;
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "Error removing user {UserId} from stream {StreamId}", connectionId, streamId);
                return Task.CompletedTask;
            }
        }

        public async Task RemoveFromAllStreams(string connectionId)
        {
            try
            {
                if (_userStreams.TryGetValue(connectionId, out var userStreams))
                {
                    foreach (var streamId in userStreams.ToList())
                    {
                        await RemoveFromStream(streamId, connectionId);
                    }
                }
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "Error removing user {UserId} from all streams", connectionId);
            }
        }

        public Task<List<StreamUser>> GetStreamUsers(string streamId)
        {
            try
            {
                if (_streams.TryGetValue(streamId, out var stream))
                {
                    return Task.FromResult(stream.Users.Values.ToList());
                }

                return Task.FromResult(new List<StreamUser>());
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "Error getting users for stream {StreamId}", streamId);
                return Task.FromResult(new List<StreamUser>());
            }
        }

        public Task<List<ActiveStream>> GetActiveStreams()
        {
            try
            {
                var activeStreams = _streams.Values
                    .Where(s => s.Status.IsLive)
                    .Select(s => new ActiveStream
                    {
                        StreamId = s.Id,
                        Info = s.Info,
                        Status = s.Status,
                        UserCount = s.Users.Count
                    })
                    .ToList();

                return Task.FromResult(activeStreams);
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "Error getting active streams");
                return Task.FromResult(new List<ActiveStream>());
            }
        }

        public Task UpdateStreamStatus(string streamId, StreamStatus status)
        {
            try
            {
                if (_streams.TryGetValue(streamId, out var stream))
                {
                    stream.Status = status;
                    stream.Status.LastActivity = DateTime.UtcNow;
                }

                return Task.CompletedTask;
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "Error updating status for stream {StreamId}", streamId);
                return Task.CompletedTask;
            }
        }
    }

    // کلاس‌های کمکی
    public class Stream
    {
        public string Id { get; set; } = string.Empty;
        public StreamInfo Info { get; set; } = new();
        public StreamStatus Status { get; set; } = new();
        public ConcurrentDictionary<string, StreamUser> Users { get; set; } = new();
        public DateTime CreatedAt { get; set; }
    }

    public class StreamUser
    {
        public string ConnectionId { get; set; } = string.Empty;
        public ClientInfo UserInfo { get; set; } = new();
        public DateTime JoinedAt { get; set; }
    }

    public class ActiveStream
    {
        public string StreamId { get; set; } = string.Empty;
        public StreamInfo Info { get; set; } = new();
        public StreamStatus Status { get; set; } = new();
        public int UserCount { get; set; }
    }
}
