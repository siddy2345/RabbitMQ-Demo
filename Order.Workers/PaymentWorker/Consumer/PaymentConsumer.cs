using System.Text.Json;
using Order.Shared.Constants;
using Order.Shared.Messages;
using Order.Shared.Messaging;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;

namespace PaymentWorker.Consumer;
// ..Consumer does not make much sense, as it also publishes but the Worker Service is already named ..Worker
internal class PaymentConsumer : BackgroundService, IAsyncDisposable
{
    private readonly IConnection _connection;
    private IChannel? _channel;
    private readonly IMessagePublisher _publisher;

    public PaymentConsumer(IConnection connection, IMessagePublisher publisher)
    {
        _connection = connection;
        _publisher = publisher;
    }


    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        _channel = await _connection.CreateChannelAsync().ConfigureAwait(false);

        await _channel.QueueDeclareAsync(
            queue: QueueNames.OrderPlaced,
            durable: true,
            exclusive: false,
            autoDelete: false).ConfigureAwait(false);

        var consumer = new AsyncEventingBasicConsumer(_channel);

        consumer.ReceivedAsync += async (sender, args) =>
        {
            var body = args.Body.ToArray();
            var message = JsonSerializer.Deserialize<OrderPlacedEvent>(body)!;

            Console.WriteLine($"Processing payment for Order {message.OrderId} - {message.Product} x{message.Quantity} @ {message.Price:C}");

            await Task.Delay(2000).ConfigureAwait(false); // Simulate payment processing time

            Console.WriteLine($"Payment approved for Order {message.OrderId}");

            await _publisher.PublishAsync(
                QueueNames.PaymentProcessed, 
                new PaymentProcessedEvent(message.OrderId, message.Product, message.Quantity, Success: true)).ConfigureAwait(false);

            await _channel.BasicAckAsync(args.DeliveryTag, multiple: false).ConfigureAwait(false);
        };

        await _channel.BasicConsumeAsync(
            queue: QueueNames.OrderPlaced,
            autoAck: false,
            consumer: consumer).ConfigureAwait(false);

        await Task.Delay(Timeout.Infinite, stoppingToken).ConfigureAwait(false);
    }

    public async ValueTask DisposeAsync()
    {
        if (_channel != null)
            await _channel.CloseAsync().ConfigureAwait(false);
    }
}
