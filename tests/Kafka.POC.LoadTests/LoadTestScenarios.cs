using Kafka.POC.Shared.Events.Payloads;
using NBomber.Contracts;
using NBomber.CSharp;

namespace Kafka.POC.LoadTests;

public class LoadTestScenarios
{
    [Fact(Skip = "Requires running API at http://localhost:5000")]
    public void PublishOrders_LoadTest_10000()
    {
        RunLoadTest(10_000, 50);
    }

    [Fact(Skip = "Requires running API at http://localhost:5000")]
    public void PublishOrders_LoadTest_50000()
    {
        RunLoadTest(50_000, 100);
    }

    [Fact(Skip = "Requires running API at http://localhost:5000")]
    public void PublishOrders_LoadTest_100000()
    {
        RunLoadTest(100_000, 200);
    }

    private static void RunLoadTest(int totalRequests, int rate)
    {
        var scenario = Scenario.Create("publish_order_created", async context =>
            {
                using var client = new HttpClient { BaseAddress = new Uri("http://localhost:5000") };
                var payload = $$"""
                                  {
                                    "memberId": "MBR-LOAD",
                                    "totalAmount": 100000,
                                    "currency": "VND",
                                    "items": []
                                  }
                                  """;

                var response = await client.PostAsync(
                    "/api/orders",
                    new StringContent(payload, System.Text.Encoding.UTF8, "application/json"));

                return response.IsSuccessStatusCode ? Response.Ok() : Response.Fail();
            })
            .WithLoadSimulations(
                Simulation.Inject(rate: rate, interval: TimeSpan.FromSeconds(1), during: TimeSpan.FromSeconds(totalRequests / rate)));

        NBomberRunner
            .RegisterScenarios(scenario)
            .Run();
    }
}
