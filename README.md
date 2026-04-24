Little demonstrators of the C#.Net interface to Apache Kafka and Confluent

Needs:
- dotnet installation (I use 10.0.203)
- A running Confluent cluster with 3 brokers and at least one schema registry
- Create the topics beforehand.
  - You will need `customers` and `messages`

There is a config.ini file you can adjust to your needs.
Note that I have not configured self-signed certificates yet. If you feel like changing that, send me a PR.

The app consumer works with the app producer.
The app webconsumer works together with the messenger app.

This is my very first C# application, although I'll let Claude take all the blame if you do not like my style.

Enjoy.
