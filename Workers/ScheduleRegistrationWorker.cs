using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using NotificationService.Core.Enums;
using NotificationService.Core.Interfaces;
using NotificationService.Infrastructure.Jobs;
using Quartz;

namespace NotificationService.Worker.Workers;

/// <summary>
/// Startup worker that reads all enabled scheduled rules from the database
/// and registers them as Quartz cron jobs. Re-runs periodically to pick up
/// new/changed rules without a restart.
/// </summary>
public class ScheduleRegistrationWorker : BackgroundService
{
    private readonly IServiceScopeFactory _scopeFactory;
    private readonly ISchedulerFactory    _schedulerFactory;
    private readonly ILogger<ScheduleRegistrationWorker> _log;
    private readonly TimeSpan _refreshInterval = TimeSpan.FromMinutes(5);

    public ScheduleRegistrationWorker(
        IServiceScopeFactory scopeFactory,
        ISchedulerFactory schedulerFactory,
        ILogger<ScheduleRegistrationWorker> log)
    {
        _scopeFactory     = scopeFactory;
        _schedulerFactory = schedulerFactory;
        _log              = log;
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        _log.LogInformation("ScheduleRegistrationWorker started");

        // Initial registration on startup
        await RegisterScheduledJobsAsync(stoppingToken);

        while (!stoppingToken.IsCancellationRequested)
        {
            await Task.Delay(_refreshInterval, stoppingToken);
            await RegisterScheduledJobsAsync(stoppingToken);
        }
    }

    private async Task RegisterScheduledJobsAsync(CancellationToken ct)
    {
        using var scope   = _scopeFactory.CreateScope();
        var ruleRepo      = scope.ServiceProvider.GetRequiredService<INotificationRuleRepository>();
        var scheduler     = await _schedulerFactory.GetScheduler(ct);

        var scheduledRules = (await ruleRepo.GetByTriggerTypeAsync(TriggerType.Scheduled, ct))
            .Where(r => !string.IsNullOrEmpty(r.CronExpression))
            .ToList();

        _log.LogInformation("Registering {Count} scheduled notification rules", scheduledRules.Count);

        foreach (var rule in scheduledRules)
        {
            var jobKey     = new JobKey($"rule-{rule.Id}", "ScheduledNotifications");
            var triggerKey = new TriggerKey($"trigger-{rule.Id}", "ScheduledNotifications");

            // Skip if already scheduled with same cron (idempotent)
            if (await scheduler.CheckExists(jobKey, ct))
            {
                var existingTriggers = await scheduler.GetTriggersOfJob(jobKey, ct);
                var existingCron     = existingTriggers.OfType<ICronTrigger>().FirstOrDefault()?.CronExpressionString;
                if (existingCron == rule.CronExpression) continue;

                _log.LogInformation("Rescheduling rule '{Name}': cron changed to {Cron}", rule.Name, rule.CronExpression);
                await scheduler.DeleteJob(jobKey, ct);
            }

            var job = JobBuilder.Create<ScheduledNotificationJob>()
                .WithIdentity(jobKey)
                .WithDescription(rule.Description)
                .UsingJobData("ruleId",   rule.Id.ToString())
                .UsingJobData("ruleName", rule.Name)
                .StoreDurably()
                .Build();

            ITrigger trigger;
            if (!string.IsNullOrEmpty(rule.CronExpression))
            {
                try
                {
                    var cronTrimmed = rule.CronExpression.Trim();
                    trigger = TriggerBuilder.Create()
                        .WithIdentity(triggerKey)
                        .ForJob(jobKey)
                        .WithCronSchedule(cronTrimmed, c => c.InTimeZone(
                            SafeGetTimeZone(rule.TimeZone)))
                        .WithDescription($"Cron: {cronTrimmed}")
                        .Build();
                }
                catch (Exception ex)
                {
                    _log.LogError(ex, "Invalid cron expression '{Cron}' for rule '{Name}' — skipping", rule.CronExpression, rule.Name);
                    continue;
                }
            }
            else if (rule.ScheduledAt.HasValue && rule.ScheduledAt > DateTime.UtcNow)
            {
                trigger = TriggerBuilder.Create()
                    .WithIdentity(triggerKey)
                    .ForJob(jobKey)
                    .StartAt(rule.ScheduledAt.Value)
                    .WithSimpleSchedule(s => s.WithRepeatCount(0))
                    .Build();
            }
            else
            {
                _log.LogWarning("Rule '{Name}' has no valid cron or future ScheduledAt — skipping", rule.Name);
                continue;
            }

            await scheduler.ScheduleJob(job, trigger, ct);
            var cronForLog = !string.IsNullOrEmpty(rule.CronExpression) ? rule.CronExpression.Trim() : "N/A";
            _log.LogInformation(
                "Scheduled rule '{Name}' [{Id}] cron='{Cron}' tz={Tz}",
                rule.Name, rule.Id, cronForLog, rule.TimeZone);
        }
    }

    private static TimeZoneInfo SafeGetTimeZone(string? tz)
    {
        if (string.IsNullOrEmpty(tz)) return TimeZoneInfo.Utc;
        try { return TimeZoneInfo.FindSystemTimeZoneById(tz); }
        catch { return TimeZoneInfo.Utc; }
    }
}
