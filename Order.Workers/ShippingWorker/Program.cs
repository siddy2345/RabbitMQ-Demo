using Order.Shared.Messaging;
using RabbitMQ.Client;
using ShippingWorker.Consumer;

var builder = Host.CreateApplicationBuilder(args);
//builder.Services.AddHostedService<Worker>();

var factory = new ConnectionFactory
{
    HostName = builder.Configuration["RabbitMq:Host"] ?? "localhost"
};

var connection = await factory.CreateConnectionAsync().ConfigureAwait(false);

builder.Services.AddSingleton(connection);
builder.Services.AddSingleton<IMessagePublisher>(await RabbitMqPublisher.CreateAsync(connection).ConfigureAwait(false)); // so paymentworker can publish as well, instead of just consuming
builder.Services.AddHostedService<ShippingConsumer>();

var host = builder.Build();
host.Run();
