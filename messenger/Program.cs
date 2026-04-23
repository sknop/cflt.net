using Confluent.Kafka;
using Confluent.SchemaRegistry;
using Confluent.SchemaRegistry.Serdes;
using ProtoTimestamp = Google.Protobuf.WellKnownTypes.Timestamp;
using shared;

using ProtoMessage = shared.Message;

string? configArg = args.Length > 0 ? args[0] : null;
var clientConfig = KafkaConfigLoader.LoadClientConfig(configArg);
var schemaRegistryConfig = KafkaConfigLoader.LoadSchemaRegistryConfig(configArg);

var producerConfig = new ProducerConfig(clientConfig) { Acks = Acks.All };

const string topic = "messages";

using var cts = new CancellationTokenSource();
Console.CancelKeyPress += (_, e) => { e.Cancel = true; cts.Cancel(); };

using var schemaRegistry = new CachedSchemaRegistryClient(schemaRegistryConfig);
using var producer = new ProducerBuilder<Null, ProtoMessage>(producerConfig)
    .SetKeySerializer(Serializers.Null)
    .SetValueSerializer(new ProtobufSerializer<ProtoMessage>(schemaRegistry))
    .Build();

Console.WriteLine($"Producing to topic '{topic}'. Type a message and press Enter, Ctrl+C to stop.");

while (!cts.IsCancellationRequested)
{
    Console.Write("> ");
    var text = Console.ReadLine();

    if (text == null || cts.IsCancellationRequested) break;
    if (text.Length == 0) continue;

    var message = new ProtoMessage
    {
        Text = text,
        Date = ProtoTimestamp.FromDateTime(DateTime.UtcNow)
    };

    try
    {
        await producer.ProduceAsync(topic, new Message<Null, ProtoMessage> { Value = message });
        Console.WriteLine($"Sent at {message.Date.ToDateTime():HH:mm:ss}");
    }
    catch (ProduceException<Null, ProtoMessage> e)
    {
        Console.WriteLine($"Failed to deliver message: {e.Error.Reason}");
    }
}

Console.WriteLine("Messenger stopped.");
