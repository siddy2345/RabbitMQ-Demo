using Order.Shared.Messaging;
using PaymentWorker.Consumer;
using RabbitMQ.Client;

var builder = Host.CreateApplicationBuilder(args);

//builder.Services.AddHostedService<Worker>();

// RabbitMQ connection setup
var factory = new ConnectionFactory
{
    HostName = builder.Configuration["RabbitMq:Host"] ?? "localhost"
};

var connection = await factory.CreateConnectionAsync().ConfigureAwait(false);

builder.Services.AddSingleton(connection);
builder.Services.AddSingleton<IMessagePublisher>(await RabbitMqPublisher.CreateAsync(connection).ConfigureAwait(false)); // so paymentworker can publish as well, instead of just consuming
builder.Services.AddHostedService<PaymentConsumer>();

var host = builder.Build();
host.Run();
