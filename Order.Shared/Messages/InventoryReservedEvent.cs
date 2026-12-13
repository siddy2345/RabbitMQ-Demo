using System;
using System.Collections.Generic;
using System.Text;

namespace Order.Shared.Messages;

public record InventoryReservedEvent(Guid OrderId, string Product, int Quantity);
