using Microsoft.AspNetCore.Mvc;
using Order.Shared.Constants;
using Order.Shared.Messages;
using Order.Shared.Messaging;

namespace Order.API.Controllers;

[Route("api/[controller]")]
[ApiController]
public class OrderController : ControllerBase
{
    private readonly IMessagePublisher _publisher;
    private readonly ILogger<OrderController> _logger;

    public OrderController(IMessagePublisher publisher, ILogger<OrderController> logger)
    {
        _publisher = publisher;
        _logger = logger;
    }

    [HttpPost("/orders")]
    public IActionResult Create(int Quantity, string Product, decimal Price)
    {
        try
        {
            var evt = new OrderPlacedEvent(
                OrderId: Guid.NewGuid(),
                Product,
                Quantity,
                Price);
            
            _publisher.PublishAsync(QueueNames.OrderPlaced, evt);
            return Ok(new { evt.OrderId, Status = "Order placed" });
        }
        catch (Exception e)
        {
            _logger.LogError(e, "Error occurred while creating order");
            return BadRequest(new { Status = "Error occurred while creating order" });
        }


    }
}
