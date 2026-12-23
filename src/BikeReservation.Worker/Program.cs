using System.Text;
using System.Text.Json;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;

const string QueueName = "tour.bikes";

var factory = new ConnectionFactory { HostName = "localhost" };
await using var connection = await factory.CreateConnectionAsync();
await using var channel = await connection.CreateChannelAsync();

// Tự khai báo hàng đợi để Worker có thể chạy trước dịch vụ gRPC
await channel.QueueDeclareAsync(
    queue: QueueName,
    durable: true,
    exclusive: false,
    autoDelete: false,
    arguments: null);

var consumer = new AsyncEventingBasicConsumer(channel);
consumer.ReceivedAsync += async (_, eventArgs) =>
{
    var json = Encoding.UTF8.GetString(eventArgs.Body.Span);
    BikeTicketMessage? ticket;

    // Câu 10: Bắt lỗi JSON sai cú pháp và reject với requeue=false
    try
    {
        ticket = JsonSerializer.Deserialize<BikeTicketMessage>(json, new JsonSerializerOptions
        {
            PropertyNameCaseInsensitive = true
        });
    }
    catch (JsonException)
    {
        Console.WriteLine($"[LOI JSON] Bo qua thong diep sai cu phap: {json}");
        await channel.BasicNackAsync(eventArgs.DeliveryTag, multiple: false, requeue: false);
        return;
    }

    if (ticket is null || string.IsNullOrWhiteSpace(ticket.TicketCode))
    {
        Console.WriteLine("[LOI DU LIEU] Thong diep rong hoac thieu ma phieu.");
        await channel.BasicNackAsync(eventArgs.DeliveryTag, multiple: false, requeue: false);
        return;
    }

    // Câu 8: In 1 dòng console gồm mã phiếu, mã chuyến và số xe
    Console.WriteLine($"Da nhan phieu: maPhieu={ticket.TicketCode}, maChuyen={ticket.TourCode}, soXe={ticket.BikeCount}");

    // Câu 10: Chỉ gửi ack sau khi đã xử lý xong
    await channel.BasicAckAsync(eventArgs.DeliveryTag, multiple: false);
};

await channel.BasicConsumeAsync(
    queue: QueueName,
    autoAck: false,
    consumer: consumer);

Console.WriteLine($"BikeReservation.Worker dang lang nghe hang doi '{QueueName}'. Nhan Ctrl+C de dung.");
await Task.Delay(Timeout.InfiniteTimeSpan);

public sealed record BikeTicketMessage(string TicketCode, string TourCode, int BikeCount);
