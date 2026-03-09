using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using NotificationService.Core.Interfaces;
using NotificationService.Infrastructure.Services;

namespace NotificationService.Worker.Workers;

/// <summary>
/// Periodically pings each registered notification channel and logs
/// a structured metrics summary. Useful for observability dashboards.
/// </summary>
public class HealthMonitorWorker : BackgroundService
{
    private readonly IServiceScopeFactory _scopeFactory;
    private readonly ILogger<HealthMonitorWorker> _log;
    private readonly TimeSpan _interval = TimeSpan.FromMinutes(1);

    public HealthMonitorWorker(IServiceScopeFactory scopeFactory, ILogger<HealthMonitorWorker> log)
    {
        _scopeFactory = scopeFactory;
        _log          = log;
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        _log.LogInformation("HealthMonitorWorker started. Interval: {Interval}", _interval);

        while (!stoppingToken.IsCancellationRequested)
        {
            await Task.Delay(_interval, stoppingToken);

            try
            {
                await RunHealthChecksAsync(stoppingToken);
                LogMetricsSummary();
            }
            catch (OperationCanceledException) { break; }
            catch (Exception ex)
            {
                _log.LogError(ex, "HealthMonitorWorker error");
            }
        }
    }

    private async Task RunHealthChecksAsync(CancellationToken ct)
    {
        using var scope  = _scopeFactory.CreateScope();
        var channels     = scope.ServiceProvider.GetServices<INotificationChannel>();
        var recordRepo   = scope.ServiceProvider.GetRequiredService<INotificationRecordRepository>();

        foreach (var channel in channels)
        {
            var result = await channel.CheckHealthAsync(ct);
            if (result.IsHealthy)
                _log.LogInformation("Channel {Channel} healthy ({Ms}ms)", channel.Channel, (int)result.ResponseTime.TotalMilliseconds);
            else
                _log.LogWarning("Channel {Channel} UNHEALTHY: {Error}", channel.Channel, result.Error);
        }

        // Log recent stats (last 1 hour)
        var from  = DateTime.UtcNow.AddHours(-1);
        var stats = await recordRepo.GetStatsAsync(from, DateTime.UtcNow, ct);

        _log.LogInformation(
            "Stats (last 1h): Total={T} Sent={S} Failed={F} Retrying={R} DeliveryRate={D:F1}%",
            stats.Total, stats.Sent, stats.Failed, stats.Retrying, stats.DeliveryRate);
    }

    private void LogMetricsSummary()
    {
        // InMemoryNotificationMetrics is a singleton — grab it from the root scope via DI
        using var scope   = _scopeFactory.CreateScope();
        var metrics       = scope.ServiceProvider.GetRequiredService<INotificationMetrics>();

        if (metrics is InMemoryNotificationMetrics m)
        {
            var counters = m.GetCounters();
            _log.LogInformation(
                "Cumulative metrics: Dispatched={D} Delivered={Ok} Failed={F} Retries={R}",
                counters.GetValueOrDefault("dispatched.total", 0),
                counters.GetValueOrDefault("delivered.total", 0),
                counters.GetValueOrDefault("failed.total", 0),
                counters.GetValueOrDefault("retries.total", 0));
        }
    }
}
