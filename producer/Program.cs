using Confluent.Kafka;
using Confluent.SchemaRegistry;
using Confluent.SchemaRegistry.Serdes;
using shared;

string? configArg = args.Length > 0 ? args[0] : null;
var clientConfig = KafkaConfigLoader.LoadClientConfig(configArg);
var schemaRegistryConfig = KafkaConfigLoader.LoadSchemaRegistryConfig(configArg);

var producerConfig = new ProducerConfig(clientConfig) { Acks = Acks.All };

const string topic = "customers";

using var schemaRegistry = new CachedSchemaRegistryClient(schemaRegistryConfig);
using var producer = new ProducerBuilder<int, Customer>(producerConfig)
    .SetKeySerializer(Serializers.Int32)
    .SetValueSerializer(new ProtobufSerializer<Customer>(schemaRegistry))
    .Build();

var random = new Random();
const int numMessages = 20;
const int largestId = 100;
var numProduced = 0;

for (int i = 0; i < numMessages; i++)
{
    int customerId = random.Next(largestId) + 1;
    var customer = new Customer
    {
        CustomerId = customerId,
        FirstName = $"first_{customerId}",
        LastName = $"last_{customerId}",
        Email = $"email_{customerId}@email.com",
        Update = DateTime.UtcNow.ToString("o"),
        Age = 18 + customerId % 50,
        Epoch = 1
    };

    try
    {
        var dr = await producer.ProduceAsync(topic, new Message<int, Customer> { Key = customerId, Value = customer });
        Console.WriteLine($"Produced event to {topic}: key = {dr.Key,-5} {customer.FirstName} {customer.LastName} (age {customer.Age})");
        numProduced++;
    }
    catch (ProduceException<int, Customer> e)
    {
        Console.WriteLine($"Failed to deliver message: {e.Error.Reason}");
    }
}

Console.WriteLine($"{numProduced} messages were produced to topic {topic}");
