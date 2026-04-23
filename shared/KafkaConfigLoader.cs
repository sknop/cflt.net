using Confluent.Kafka;
using Microsoft.Extensions.Configuration;

namespace shared;

public static class KafkaConfigLoader
{
    public static ClientConfig Load(string? configFilePath = null)
    {
        var path = configFilePath ?? Path.Combine(AppContext.BaseDirectory, "config.ini");
        if (!Path.IsPathRooted(path))
            path = Path.Combine(AppContext.BaseDirectory, path);

        var configuration = new ConfigurationBuilder()
            .AddIniFile(path)
            .Build();

        var clientConfig = new ClientConfig
        {
            BootstrapServers = configuration["bootstrap.servers"]
        };

        if (!string.IsNullOrEmpty(configuration["security.protocol"]))
            clientConfig.SecurityProtocol = Enum.Parse<SecurityProtocol>(configuration["security.protocol"]!);

        if (!string.IsNullOrEmpty(configuration["sasl.mechanism"]))
            clientConfig.SaslMechanism = Enum.Parse<SaslMechanism>(configuration["sasl.mechanism"]!);

        if (!string.IsNullOrEmpty(configuration["sasl.username"]))
            clientConfig.SaslUsername = configuration["sasl.username"];

        if (!string.IsNullOrEmpty(configuration["sasl.password"]))
            clientConfig.SaslPassword = configuration["sasl.password"];

        return clientConfig;
    }
}
