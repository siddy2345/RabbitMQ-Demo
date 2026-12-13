using Order.Shared.Messaging;
using RabbitMQ.Client;

var builder = WebApplication.CreateBuilder(args);

// Add services to the container.

builder.Services.AddControllers();
// Learn more about configuring OpenAPI at https://aka.ms/aspnet/openapi
builder.Services.AddOpenApi();

// Swagger
builder.Services.AddEndpointsApiExplorer();
builder.Services.AddSwaggerGen();

// RabbitMQ
var factory = new ConnectionFactory()
{
    HostName = builder.Configuration["RabbitMq:Host"] ?? "localhost"
};
var connection = await factory.CreateConnectionAsync().ConfigureAwait(false);
var publisher = await RabbitMqPublisher.CreateAsync(connection).ConfigureAwait(false);

builder.Services.AddSingleton<IMessagePublisher>(publisher);

var app = builder.Build();

// Configure the HTTP request pipeline.
if (app.Environment.IsDevelopment())
{
    app.UseSwagger();
    app.UseSwaggerUI();

    app.MapOpenApi();
}

app.UseHttpsRedirection();

app.UseAuthorization();

app.MapControllers();

app.Run();
