using Kafka.POC.Application.Handlers;
using Kafka.POC.Infrastructure.DependencyInjection;
using Kafka.POC.Infrastructure.Persistence;
using Microsoft.EntityFrameworkCore;
using Serilog;

var builder = WebApplication.CreateBuilder(args);

Log.Logger = new LoggerConfiguration()
    .ReadFrom.Configuration(builder.Configuration)
    .Enrich.FromLogContext()
    .WriteTo.Console()
    .CreateLogger();

builder.Host.UseSerilog();
builder.Services.AddApplication();
builder.Services.AddKafkaInfrastructure(builder.Configuration, includeOutboxProcessor: true);
builder.Services.AddKafkaOpenTelemetry(builder.Configuration, "kafka-poc-producer");

var app = builder.Build();

using (var scope = app.Services.CreateScope())
{
    var db = scope.ServiceProvider.GetRequiredService<AppDbContext>();
    await db.Database.MigrateAsync();
}

app.MapHealthChecks("/health");

await app.RunAsync();
