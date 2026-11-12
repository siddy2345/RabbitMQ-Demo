using System.Text.Json;
using Order.Shared.Constants;
using Order.Shared.Messages;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;

namespace PaymentWorker.Consumer;

internal class PaymentConsumer : BackgroundService, IAsyncDisposable
{
    private readonly IConnection _connection;
    private IChannel? _channel;

    public PaymentConsumer(IConnection connection)
    {
        _connection = connection;
    }


    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        _channel = await _connection.CreateChannelAsync();

        await _channel.QueueDeclareAsync(
            queue: QueueNames.OrderPlaced,
            durable: true,
            exclusive: false,
            autoDelete: false );

        var consumer = new AsyncEventingBasicConsumer(_channel);

        consumer.ReceivedAsync += async (sender, args) =>
        {
            var body = args.Body.ToArray();
            var message = JsonSerializer.Deserialize<OrderPlacedEvent>(body);

            Console.WriteLine($"Processing payment for Order {message.OrderId} - {message.Product} x{message.Quantity} @ {message.Price:C}");

            await Task.Delay(2000); // Simulate payment processing time

            Console.WriteLine($"Payment approved for Order {message.OrderId}");

            await _channel.BasicAckAsync(args.DeliveryTag, multiple: false);
        };

        await _channel.BasicConsumeAsync(
            queue: QueueNames.OrderPlaced,
            autoAck: false,
            consumer: consumer);

        await Task.Delay(Timeout.Infinite, stoppingToken);
    }

    public async ValueTask DisposeAsync()
    {
        if (_channel != null) 
            await _channel.CloseAsync();
    }
}
