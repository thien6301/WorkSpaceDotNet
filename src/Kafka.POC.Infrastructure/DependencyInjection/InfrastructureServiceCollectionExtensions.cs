using Confluent.Kafka;
using Kafka.POC.Application.Abstractions;
using Kafka.POC.Infrastructure.Configuration;
using Kafka.POC.Infrastructure.Kafka;
using Kafka.POC.Infrastructure.Observability;
using Kafka.POC.Infrastructure.Persistence;
using Kafka.POC.Infrastructure.Serialization;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Diagnostics.HealthChecks;
using OpenTelemetry.Metrics;
using OpenTelemetry.Resources;
using OpenTelemetry.Trace;

namespace Kafka.POC.Infrastructure.DependencyInjection;

public static class InfrastructureServiceCollectionExtensions
{
    public static IServiceCollection AddKafkaInfrastructure(
        this IServiceCollection services,
        IConfiguration configuration,
        bool includeConsumer = false,
        bool includeOutboxProcessor = false)
    {
        services.Configure<KafkaOptions>(configuration.GetSection(KafkaOptions.SectionName));
        services.Configure<OpenTelemetryOptions>(configuration.GetSection(OpenTelemetryOptions.SectionName));

        services.AddDbContext<AppDbContext>(options =>
            options.UseSqlServer(configuration.GetConnectionString("DefaultConnection")));

        services.AddSingleton<IEventSerializer, JsonEventSerializer>();
        services.AddSingleton<ITopicNameResolver, TopicNameResolver>();
        services.AddScoped<IOutboxRepository, OutboxRepository>();
        services.AddScoped<IInboxRepository, InboxRepository>();
        services.AddScoped<ICommissionRepository, CommissionRepository>();
        services.AddScoped<IOrderRepository, OrderRepository>();

        services.AddSingleton<IProducer<string, byte[]>>(sp =>
        {
            var options = sp.GetRequiredService<Microsoft.Extensions.Options.IOptions<KafkaOptions>>().Value;
            return new ProducerBuilder<string, byte[]>(KafkaClientFactory.CreateProducerConfig(options)).Build();
        });

        services.AddSingleton<IKafkaEventPublisher, KafkaEventPublisher>();

        if (includeConsumer)
        {
            services.AddSingleton<IConsumer<string, byte[]>>(sp =>
            {
                var options = sp.GetRequiredService<Microsoft.Extensions.Options.IOptions<KafkaOptions>>().Value;
                return new ConsumerBuilder<string, byte[]>(KafkaClientFactory.CreateConsumerConfig(options)).Build();
            });

            services.AddHostedService<KafkaConsumerBackgroundService>();
        }

        if (includeOutboxProcessor)
        {
            services.AddHostedService<OutboxProcessorBackgroundService>();
        }

        services.AddHealthChecks()
            .AddDbContextCheck<AppDbContext>("database")
            .AddCheck("kafka-config", () =>
            {
                var bootstrap = configuration["Kafka:BootstrapServers"];
                return string.IsNullOrWhiteSpace(bootstrap)
                    ? HealthCheckResult.Unhealthy("Kafka bootstrap servers not configured")
                    : HealthCheckResult.Healthy();
            });

        return services;
    }

    public static IServiceCollection AddKafkaOpenTelemetry(
        this IServiceCollection services,
        IConfiguration configuration,
        string serviceName,
        Action<MeterProviderBuilder>? configureMetrics = null)
    {
        var otelOptions = configuration.GetSection(OpenTelemetryOptions.SectionName).Get<OpenTelemetryOptions>()
            ?? new OpenTelemetryOptions { ServiceName = serviceName };

        services.AddOpenTelemetry()
            .ConfigureResource(resource => resource.AddService(otelOptions.ServiceName))
            .WithTracing(tracing => tracing
                .AddSource(KafkaTelemetry.ActivitySourceName)
                .AddHttpClientInstrumentation()
                .AddAspNetCoreInstrumentation())
            .WithMetrics(metrics =>
            {
                metrics
                    .AddMeter(KafkaTelemetry.MeterName)
                    .AddAspNetCoreInstrumentation()
                    .AddHttpClientInstrumentation();

                configureMetrics?.Invoke(metrics);
            });

        return services;
    }
}
