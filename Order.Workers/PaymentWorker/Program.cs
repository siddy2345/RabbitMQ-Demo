using PaymentWorker.Consumer;
using RabbitMQ.Client;

var builder = Host.CreateApplicationBuilder(args);

//builder.Services.AddHostedService<Worker>();

// RabbitMQ connection setup
var factory = new ConnectionFactory
{
    HostName = builder.Configuration["RabbitMq:Host"] ?? "localhost"
};

var connection = await factory.CreateConnectionAsync();

builder.Services.AddSingleton(connection);
builder.Services.AddHostedService<PaymentConsumer>();

var host = builder.Build();
host.Run();
