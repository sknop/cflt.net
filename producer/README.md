# Kafka Producer

A simple Confluent Kafka producer written in C# for .NET, designed to run on macOS.

## Prerequisites

- .NET 6.0 or later
- Confluent Kafka cluster

## Configuration

Edit `config.ini` to specify your Kafka settings using INI key=value format:

```ini
BootstrapServers=localhost:9092
SchemaRegistryUrl=http://localhost:8081
```

For plaintext connections, only set the bootstrap servers. For authenticated connections, also add:

```ini
SecurityProtocol=SaslSsl
SaslMechanism=Plain
SaslUsername=your-username
SaslPassword=your-password
```

Configuration keys:
- `BootstrapServers`: Comma-separated list of Kafka brokers
- `SchemaRegistryUrl`: URL of the Confluent Schema Registry (not used in this simple producer)
- `SecurityProtocol`: Set to `SaslSsl` or `Ssl` for encrypted connections
- `SaslMechanism`: Set to `Plain`, `ScramSha256`, or `ScramSha512` for SASL authentication
- `SaslUsername`: Username for SASL authentication
- `SaslPassword`: Password for SASL authentication

This INI format is compatible with tools like `kcat` (kafkacat).

## Running the Application

1. Ensure your Kafka cluster is running and accessible.
2. Update `config.ini` with your bootstrap servers.
3. Run the application:

```bash
dotnet run
```

Or specify a custom config file path:

```bash
dotnet run /path/to/custom/config.ini
```

The producer will generate 10 random purchase events and send them to the "purchases" topic.
## Example Configurations

### Plaintext Connection (Local Development)
```ini
bootstrap.servers=localhost:9092
schema.registry.url=http://localhost:8081
```

### SSL/TLS Connection
```ini
bootstrap.servers=kafka-broker.example.com:9093
schema.registry.url=https://schema-registry.example.com:8085
security.protocol=SaslSsl
```

### SASL/PLAIN Authentication (Confluent Cloud)
```ini
bootstrap.servers=pkc-abc123.region.provider.confluent.cloud:9092
schema.registry.url=https://psrc-xyz789.region.provider.confluent.cloud
security.protocol=SaslSsl
sasl.mechanism=Plain
sasl.username=your-api-key
sasl.password=your-api-secret
```

### SASL/SCRAM Authentication
```ini
bootstrap.servers=kafka-broker.example.com:9093
security.protocol=SaslSsl
sasl.mechanism=ScramSha256
sasl.username=your-username
sasl.password=your-password
```
## Troubleshooting

- If you encounter connection errors, verify your `BootstrapServers` are correct and accessible.
- For SSL/SASL authentication, set the appropriate security parameters in `config.json`.
- Ensure the "purchases" topic exists in your Kafka cluster.