using Confluent.Kafka;
using Confluent.Kafka.SyncOverAsync;
using Confluent.SchemaRegistry;
using Confluent.SchemaRegistry.Serdes;
using shared;

string? configArg = args.Length > 0 ? args[0] : null;
var clientConfig = KafkaConfigLoader.LoadClientConfig(configArg);
var schemaRegistryConfig = KafkaConfigLoader.LoadSchemaRegistryConfig(configArg);

var consumerConfig = new ConsumerConfig(clientConfig)
{
    GroupId = "cflt-net-consumer",
    AutoOffsetReset = AutoOffsetReset.Earliest
};

const string topic = "customers";

using var cts = new CancellationTokenSource();
Console.CancelKeyPress += (_, e) => { e.Cancel = true; cts.Cancel(); };

using var schemaRegistry = new CachedSchemaRegistryClient(schemaRegistryConfig);
using var consumer = new ConsumerBuilder<int, Customer>(consumerConfig)
    .SetKeyDeserializer(Deserializers.Int32)
    .SetValueDeserializer(new ProtobufDeserializer<Customer>().AsSyncOverAsync())
    .Build();

consumer.Subscribe(topic);

Console.WriteLine($"Consuming from topic '{topic}'. Press Ctrl+C to stop.");

try
{
    while (true)
    {
        var result = consumer.Consume(cts.Token);
        var c = result.Message.Value;
        Console.WriteLine($"Consumed event: key = {result.Message.Key,-5} {c.FirstName} {c.LastName} age = {c.Age} email = {c.Email}");
    }
}
catch (OperationCanceledException) { }
finally
{
    consumer.Close();
}
