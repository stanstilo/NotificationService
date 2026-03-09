using System.Text.Json;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using NotificationService.Core.DTOs;
using NotificationService.Core.Enums;

namespace NotificationService.Worker.Workers;

/// <summary>
/// Long-running IHostedService that polls a configurable event source for
/// inbound SystemEvents and routes them through the EventProcessor pipeline.
///
/// In production: replace the polling simulation with:
///   - Azure Service Bus / RabbitMQ / Kafka consumer
///   - Redis pub/sub subscriber
///   - gRPC stream listener
/// </summary>
public class EventListenerWorker : BackgroundService
{
    private readonly IServiceScopeFactory _scopeFactory;
    private readonly ILogger<EventListenerWorker> _log;
    private readonly EventListenerOptions _opts;

    public EventListenerWorker(
        IServiceScopeFactory scopeFactory,
        ILogger<EventListenerWorker> log,
        IOptions<EventListenerOptions> opts)
    {
        _scopeFactory = scopeFactory;
        _log          = log;
        _opts         = opts.Value;
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        _log.LogInformation("EventListenerWorker started. Poll interval: {Interval}s",
            _opts.PollIntervalSeconds);

        while (!stoppingToken.IsCancellationRequested)
        {
            try
            {
                await ProcessPendingEventsAsync(stoppingToken);
            }
            catch (OperationCanceledException) { break; }
            catch (Exception ex)
            {
                _log.LogError(ex, "EventListenerWorker encountered an error");
            }

            await Task.Delay(TimeSpan.FromSeconds(_opts.PollIntervalSeconds), stoppingToken);
        }

        _log.LogInformation("EventListenerWorker stopped.");
    }

    private async Task ProcessPendingEventsAsync(CancellationToken ct)
    {
        var events = await FetchEventsAsync(ct);
        if (!events.Any()) return;

        _log.LogInformation("Fetched {Count} event(s) to process", events.Count());

        using var scope = _scopeFactory.CreateScope();
        var processor = scope.ServiceProvider.GetRequiredService<Core.Interfaces.IEventProcessor>();

        foreach (var evt in events)
        {
            if (ct.IsCancellationRequested) break;

            _log.LogDebug("Processing event: {Name} from {Source}", evt.EventName, evt.SourceSystem);
            await processor.ProcessAsync(evt, ct);
        }
    }

    /// <summary>
    /// Stub: replace with actual message queue consumer.
    /// For demo purposes, emits realistic synthetic events every N poll cycles.
    /// </summary>
    private Task<IEnumerable<SystemEvent>> FetchEventsAsync(CancellationToken ct)
    {
        // Only emit events occasionally in simulation mode
        if (!_opts.SimulateEvents || DateTime.UtcNow.Second % 30 != 0)
            return Task.FromResult(Enumerable.Empty<SystemEvent>());

        var rng = new Random();
        var eventTypes = new[]
        {
            ("SystemAlert",       EventType.SystemAlert,       new Dictionary<string, object> { ["alert_name"] = "High CPU Usage", ["message"] = "CPU at 94% for 5 minutes", ["severity"] = "warning", ["severity_color"] = "#d69e2e" }),
            ("ThresholdBreached", EventType.ThresholdBreached, new Dictionary<string, object> { ["alert_name"] = "Memory Threshold", ["message"] = "Memory usage exceeded 85%", ["severity"] = "critical", ["severity_color"] = "#e53e3e" }),
            ("SecurityEvent",     EventType.SecurityEvent,     new Dictionary<string, object> { ["alert_name"] = "Failed Login Spike", ["message"] = "15 failed login attempts in 60s", ["severity"] = "high", ["severity_color"] = "#c53030" }),
        };

        var (name, evtType, payload) = eventTypes[rng.Next(eventTypes.Length)];
        payload["occurred_at"]  = DateTime.UtcNow.ToString("yyyy-MM-dd HH:mm:ss UTC");
        payload["system_name"] = "Production Platform";

        var evt = new SystemEvent(
            EventName:      name,
            EventType:      evtType,
            SourceSystem:   "MonitoringAgent",
            CorrelationId:  Guid.NewGuid().ToString("N")[..12],
            OccurredAt:     DateTime.UtcNow,
            Payload:        payload
        );

        return Task.FromResult<IEnumerable<SystemEvent>>(new[] { evt });
    }
}

public class EventListenerOptions
{
    public int PollIntervalSeconds { get; set; } = 10;
    public bool SimulateEvents { get; set; } = true;
    public string? QueueConnectionString { get; set; }
    public string? QueueName { get; set; }
}
