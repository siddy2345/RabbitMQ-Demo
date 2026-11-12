namespace Order.Shared.Messages;

public record PaymentProcessedEvent(Guid OrderId, bool Success);