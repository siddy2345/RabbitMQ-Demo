using System.Text.Json;
using RabbitMQ.Client;

namespace Order.Shared.Messaging;

public class RabbitMqPublisher : IMessagePublisher
{
    private readonly IChannel _channel;

    public RabbitMqPublisher(IChannel channel)
    {
        _channel = channel;
    }

    public static async Task<RabbitMqPublisher> CreateAsync(IConnection connection)
    {
        var channel = await connection.CreateChannelAsync().ConfigureAwait(false);
        return new RabbitMqPublisher(channel);
    }

    public async Task PublishAsync<T>(string queueName, T message)
    {
        var body = JsonSerializer.SerializeToUtf8Bytes(message);

        await _channel.QueueDeclareAsync(queueName, durable: true, exclusive: false, autoDelete: false).ConfigureAwait(false);
        await _channel.BasicPublishAsync(exchange: "", routingKey: queueName, body: body).ConfigureAwait(false);
    }
}
