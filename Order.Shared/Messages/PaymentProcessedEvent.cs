namespace Order.Shared.Messages;

public record PaymentProcessedEvent(Guid OrderId, string Product, int Quantity, bool Success);