using Confluent.Kafka;
using Confluent.Kafka.SyncOverAsync;
using Confluent.SchemaRegistry;
using Confluent.SchemaRegistry.Serdes;
using shared;

using ProtoMessage = shared.Message;

public class KafkaConsumerService(AppSettings settings, MessageHub hub) : BackgroundService
{
    protected override Task ExecuteAsync(CancellationToken stoppingToken) => Task.Run(() =>
    {
        var clientConfig = KafkaConfigLoader.LoadClientConfig(settings.ConfigFile);
        var schemaRegistryConfig = KafkaConfigLoader.LoadSchemaRegistryConfig(settings.ConfigFile);

        var consumerConfig = new ConsumerConfig(clientConfig)
        {
            GroupId = "webconsumer",
            AutoOffsetReset = AutoOffsetReset.Earliest
        };

        using var schemaRegistry = new CachedSchemaRegistryClient(schemaRegistryConfig);
        using var consumer = new ConsumerBuilder<Null, ProtoMessage>(consumerConfig)
            .SetKeyDeserializer(Deserializers.Null)
            .SetValueDeserializer(new ProtobufDeserializer<ProtoMessage>().AsSyncOverAsync())
            .Build();

        consumer.Subscribe("messages");

        try
        {
            while (!stoppingToken.IsCancellationRequested)
            {
                var result = consumer.Consume(stoppingToken);
                var msg = result.Message.Value;
                hub.Broadcast(new MessageEvent(msg.Text, msg.Date.ToDateTime().ToString("o")));
            }
        }
        catch (OperationCanceledException) { }
        finally
        {
            consumer.Close();
        }
    }, stoppingToken);
}
