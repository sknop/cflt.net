# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Commands

```bash
# Build the solution
dotnet build

# Run the producer (from repo root)
dotnet run --project producer/

# Run with a custom config file
dotnet run --project producer/ -- /path/to/config.ini

# Run the consumer
dotnet run --project consumer/

# Restore dependencies
dotnet restore
```

No test projects or linting tools are configured.

## Architecture

This is a .NET 10.0 solution (`CFLT.NET.slnx`) for Apache Kafka integration via Confluent.Kafka, structured as three projects:

- **producer/** — functional Kafka producer; sends 20 simulated purchase events to the `purchases` topic
- **consumer/** — placeholder (`Hello, World!`); not yet implemented
- **shared/** — empty library stub intended for shared models/utilities

### Producer flow

`producer/Program.cs` uses top-level statements:
1. Loads `config.ini` (or a path passed as `args[0]`) via `Microsoft.Extensions.Configuration`
2. Conditionally applies SASL/SSL settings if `security.protocol` is present in config
3. Builds a `ProducerBuilder<string, string>` with `Acks.All`
4. Produces 20 messages with random keys (user names) and values (items) to the `purchases` topic using async delivery callbacks
5. Flushes and exits

### Configuration

Config is INI format, compatible with `kcat`. Keys use lowercase dot-notation:

```ini
bootstrap.servers=localhost:9092
schema.registry.url=http://localhost:8081
# Optional for authenticated clusters:
security.protocol=SaslSsl
sasl.mechanism=Plain
sasl.username=<api-key>
sasl.password=<api-secret>
```

`config.json` in the producer directory is an alternative format reference but `config.ini` takes precedence at runtime.
