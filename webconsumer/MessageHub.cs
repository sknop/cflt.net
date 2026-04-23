using System.Threading.Channels;

public record MessageEvent(string Text, string Date);

public class MessageHub
{
    private readonly List<Channel<MessageEvent>> _subscribers = new();
    private readonly object _lock = new();

    public Channel<MessageEvent> Subscribe()
    {
        var channel = Channel.CreateUnbounded<MessageEvent>();
        lock (_lock) _subscribers.Add(channel);
        return channel;
    }

    public void Unsubscribe(Channel<MessageEvent> channel)
    {
        lock (_lock) _subscribers.Remove(channel);
        channel.Writer.TryComplete();
    }

    public void Broadcast(MessageEvent evt)
    {
        lock (_lock)
            foreach (var ch in _subscribers)
                ch.Writer.TryWrite(evt);
    }
}
