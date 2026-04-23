using Confluent.Kafka;
using Confluent.SchemaRegistry;
using Microsoft.Extensions.Configuration;

namespace shared;

public static class KafkaConfigLoader
{
    private static IConfiguration LoadIni(string? configFilePath)
    {
        var path = Resolve(configFilePath);

        return new ConfigurationBuilder()
            .SetBasePath(Path.GetDirectoryName(path)!)
            .AddIniFile(Path.GetFileName(path))
            .Build();
    }

    // Walks up from the current directory until the file is found.
    // dotnet run --project X/ sets CWD to the project directory, so relative
    // paths like "config.ini" would not resolve to the solution root without this.
    private static string Resolve(string? configFilePath)
    {
        var filename = configFilePath ?? "config.ini";

        if (Path.IsPathRooted(filename))
            return filename;

        var dir = Directory.GetCurrentDirectory();
        while (true)
        {
            var candidate = Path.Combine(dir, filename);
            if (File.Exists(candidate)) return candidate;
            var parent = Path.GetDirectoryName(dir);
            if (parent == null || parent == dir)
                return Path.GetFullPath(filename); // not found; let AddIniFile produce the error
            dir = parent;
        }
    }

    public static ClientConfig LoadClientConfig(string? configFilePath = null)
    {
        var configuration = LoadIni(configFilePath);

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

    public static SchemaRegistryConfig LoadSchemaRegistryConfig(string? configFilePath = null)
    {
        var configuration = LoadIni(configFilePath);
        return new SchemaRegistryConfig { Url = configuration["schema.registry.url"] };
    }
}
