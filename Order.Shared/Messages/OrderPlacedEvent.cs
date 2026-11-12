namespace Order.Shared.Messages;

public record OrderPlacedEvent(Guid OrderId, string Product, int Quantity, decimal Price);
