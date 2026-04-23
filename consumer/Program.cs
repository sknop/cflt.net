using Confluent.Kafka;
using shared;

var clientConfig = KafkaConfigLoader.Load(args.Length > 0 ? args[0] : null);
var config = new ConsumerConfig(clientConfig)
{
    GroupId = "cflt-net-consumer",
    AutoOffsetReset = AutoOffsetReset.Earliest
};

const string topic = "purchases";

using var consumer = new ConsumerBuilder<string, string>(config).Build();
consumer.Subscribe(topic);

Console.CancelKeyPress += (_, e) =>
{
    e.Cancel = true;
    consumer.Close();
};

Console.WriteLine($"Consuming from topic '{topic}'. Press Ctrl+C to stop.");

try
{
    while (true)
    {
        var result = consumer.Consume();
        Console.WriteLine($"Consumed event: key = {result.Message.Key,-10} value = {result.Message.Value}");
    }
}
catch (OperationCanceledException) { }
