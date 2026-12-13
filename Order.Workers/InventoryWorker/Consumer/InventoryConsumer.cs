using Order.Shared.Constants;
using Order.Shared.Messages;
using Order.Shared.Messaging;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;
using System.Text.Json;

namespace InventoryWorker.Consumer;

public class InventoryConsumer : BackgroundService, IAsyncDisposable
{
    private readonly IConnection _connection;
    private readonly IMessagePublisher _publisher;
    private IChannel? _channel;

    public InventoryConsumer(IConnection connection, IMessagePublisher publisher)
    {
        _connection = connection;
        _publisher = publisher;
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        _channel = await _connection.CreateChannelAsync().ConfigureAwait(false);

        await _channel.QueueDeclareAsync(
            QueueNames.PaymentProcessed,
            durable: true,
            exclusive: false,
            autoDelete: false).ConfigureAwait(false);

        var consumer = new AsyncEventingBasicConsumer(_channel);
        consumer.ReceivedAsync += async (_, args) =>
        {
            var evt = JsonSerializer.Deserialize<PaymentProcessedEvent>(args.Body.Span)!;

            if (!evt.Success)
            {
                await _channel.BasicAckAsync(args.DeliveryTag, false).ConfigureAwait(false); // nothing to reserve
            }

            Console.WriteLine($"Reserving stock for Order {evt.OrderId}");
            await Task.Delay(500, stoppingToken).ConfigureAwait(false);

            await _publisher.PublishAsync(
                QueueNames.InventoryReserved,
                new InventoryReservedEvent(evt.OrderId, evt.Product, evt.Quantity)).ConfigureAwait(false);

            await _channel.BasicAckAsync(args.DeliveryTag, false).ConfigureAwait(false);
        };

        await _channel.BasicConsumeAsync(QueueNames.PaymentProcessed, autoAck: false, consumer).ConfigureAwait(false);
        await Task.Delay(Timeout.Infinite, stoppingToken).ConfigureAwait(false);
    }

    public async ValueTask DisposeAsync()
    {
        if (_channel != null)
            await _channel.CloseAsync().ConfigureAwait(false);
    }
}
