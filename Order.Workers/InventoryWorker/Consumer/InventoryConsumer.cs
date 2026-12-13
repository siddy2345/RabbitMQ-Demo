using Order.Shared.Constants;
using Order.Shared.Messages;
using Order.Shared.Messaging;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;
using System.Text.Json;

namespace InventoryWorker.Consumer;

public class InventoryConsumer : BackgroundService
{
    private readonly IConnection _connection;
    private readonly IMessagePublisher _publisher;

    public InventoryConsumer(IConnection connection, IMessagePublisher publisher)
    {
        _connection = connection;
        _publisher = publisher;
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        var channel = await _connection.CreateChannelAsync().ConfigureAwait(false);

        await channel.QueueDeclareAsync(
            QueueNames.PaymentProcessed,
            durable: true,
            exclusive: false,
            autoDelete: false).ConfigureAwait(false);

        var consumer = new AsyncEventingBasicConsumer(channel);
        consumer.ReceivedAsync += async (_, args) =>
        {
            var evt = JsonSerializer.Deserialize<PaymentProcessedEvent>(args.Body.Span)!;

            if (!evt.Success)
            {
                await channel.BasicAckAsync(args.DeliveryTag, false).ConfigureAwait(false); // nothing to reserve
            }

            Console.WriteLine($"Reserving stock for Order {evt.OrderId}");
            await Task.Delay(500, stoppingToken).ConfigureAwait(false);

            await _publisher.PublishAsync(
                QueueNames.InventoryReserved,
                new InventoryReservedEvent(evt.OrderId, evt.Product, evt.Quantity)).ConfigureAwait(false);

            await channel.BasicAckAsync(args.DeliveryTag, false).ConfigureAwait(false);
        };

        await channel.BasicConsumeAsync(QueueNames.PaymentProcessed, autoAck: false, consumer).ConfigureAwait(false);
        await Task.Delay(Timeout.Infinite, stoppingToken).ConfigureAwait(false);
    }
}
