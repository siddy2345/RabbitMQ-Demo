using Order.Shared.Constants;
using Order.Shared.Messages;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;
using System.Text.Json;

namespace ShippingWorker.Consumer;

public class ShippingConsumer : BackgroundService, IAsyncDisposable
{
    private readonly IConnection _connection;
    private IChannel? _channel;

    public ShippingConsumer(IConnection connection)
    {
        _connection = connection;
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        _channel = await _connection.CreateChannelAsync().ConfigureAwait(false);

        await _channel.QueueDeclareAsync(
            QueueNames.InventoryReserved,
            durable: true,
            exclusive: false,
            autoDelete: false).ConfigureAwait(false);

        var consumer = new AsyncEventingBasicConsumer(_channel);
        consumer.ReceivedAsync += async (_, args) =>
        {
            var evt = JsonSerializer.Deserialize<InventoryReservedEvent>(args.Body.Span)!;

            Console.WriteLine($"Shipping {evt.Quantity}x {evt.Product} for Order {evt.OrderId}");
            await Task.Delay(500, stoppingToken).ConfigureAwait(false);

            await _channel.BasicAckAsync(args.DeliveryTag, false).ConfigureAwait(false);
        };

        await _channel.BasicConsumeAsync(QueueNames.InventoryReserved, autoAck: false, consumer).ConfigureAwait(false);
        await Task.Delay(Timeout.Infinite, stoppingToken).ConfigureAwait(false);
    }

    public async ValueTask DisposeAsync()
    {
        if (_channel != null)
            await _channel.CloseAsync().ConfigureAwait(false);
    }
}
