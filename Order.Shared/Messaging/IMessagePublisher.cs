namespace Order.Shared.Messaging;

public interface IMessagePublisher
{
    Task PublishAsync<T>(string queueName, T message);
}
