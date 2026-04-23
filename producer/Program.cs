using Confluent.Kafka;
using shared;

var clientConfig = KafkaConfigLoader.Load(args.Length > 0 ? args[0] : null);
var config = new ProducerConfig(clientConfig) { Acks = Acks.All };

const string topic = "purchases";

string[] users = { "eabara", "jsmith", "sgarcia", "jbernard", "htanaka", "awalther" };
string[] items = { "book", "alarm clock", "t-shirts", "gift card", "batteries" };

using (var producer = new ProducerBuilder<string, string>(config).Build())
{
    var numProduced = 0;
    Random rnd = new Random();
    const int numMessages = 20;
    for (int i = 0; i < numMessages; ++i)
    {
        var user = users[rnd.Next(users.Length)];
        var item = items[rnd.Next(items.Length)];

        producer.Produce(topic, new Message<string, string> { Key = user, Value = item },
            (deliveryReport) =>
            {
                if (deliveryReport.Error.Code != ErrorCode.NoError) {
                    Console.WriteLine($"Failed to deliver message: {deliveryReport.Error.Reason}");
                }
                else {
                    var tpo = deliveryReport.TopicPartitionOffset;
                    Console.WriteLine($"Produced event to topic {topic}: key = {user,-10} value = {item} in {tpo} : Topic: {tpo.Topic}, Partition: {tpo.Partition}, Offset: {tpo.Offset}");
                    numProduced += 1;
                }
            });
    }

    producer.Flush(TimeSpan.FromSeconds(10));
    Console.WriteLine($"{numProduced} messages were produced to topic {topic}");
}
