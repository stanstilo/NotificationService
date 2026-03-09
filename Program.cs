using NotificationService.Infrastructure;
using NotificationService.Infrastructure.Data;
using NotificationService.Worker.Workers;
using Serilog;
using Serilog.Events;

// ── Bootstrap logger (captures startup errors) ────────────────────────────────
Log.Logger = new LoggerConfiguration()
    .MinimumLevel.Information()
    .WriteTo.Console()
    .CreateBootstrapLogger();

try
{
    Log.Information("Starting Notification Microservice...");

    var host = Host.CreateDefaultBuilder(args)
        // ── Serilog ─────────────────────────────────────────────────────────
        .UseSerilog((ctx, services, cfg) =>
        {
            cfg
                .ReadFrom.Configuration(ctx.Configuration)
                .ReadFrom.Services(services)
                .MinimumLevel.Debug()
                .MinimumLevel.Override("Microsoft", LogEventLevel.Warning)
                .MinimumLevel.Override("Quartz",    LogEventLevel.Warning)
                .Enrich.FromLogContext()
                .Enrich.WithEnvironmentName()
                .Enrich.WithThreadId()
                .WriteTo.Console(
                    outputTemplate: "[{Timestamp:HH:mm:ss} {Level:u3}] {SourceContext} | {Message:lj}{NewLine}{Exception}")
                .WriteTo.File(
                    path: "logs/notification-.log",
                    rollingInterval: RollingInterval.Day,
                    retainedFileCountLimit: 7,
                    outputTemplate: "{Timestamp:yyyy-MM-dd HH:mm:ss.fff zzz} [{Level:u3}] [{ThreadId}] {SourceContext} | {Message:lj}{NewLine}{Exception}");
        })

        .ConfigureServices((ctx, services) =>
        {
            var config = ctx.Configuration;

            // ── Infrastructure (DB, repos, channels, Quartz) ─────────────────
            services.AddInfrastructure(config);

            // ── Worker options ────────────────────────────────────────────────
            services.Configure<EventListenerOptions>(config.GetSection("EventListener"));

            // ── Background workers ────────────────────────────────────────────
            services.AddHostedService<ScheduleRegistrationWorker>(); // Must run before EventListener
            services.AddHostedService<EventListenerWorker>();
            services.AddHostedService<HealthMonitorWorker>();
        })
        .Build();

    // ── Seed database on startup ──────────────────────────────────────────────
    using (var scope = host.Services.CreateScope())
    {
        var seeder = scope.ServiceProvider.GetRequiredService<DatabaseSeeder>();
        await seeder.SeedAsync();
    }

    Log.Information("All workers registered. Notification Service running...");
    await host.RunAsync();
}
catch (Exception ex)
{
    Log.Fatal(ex, "Notification Microservice terminated unexpectedly");
    return 1;
}
finally
{
    Log.CloseAndFlush();
}

return 0;
