using System.Text;
using System.Text.Json;
using BikeReservation.Grpc;
using Grpc.Core;
using RabbitMQ.Client;

namespace BikeReservation.GrpcService.Services;

public sealed class BikeReservationService : BikeReservation.Grpc.BikeReservationService.BikeReservationServiceBase
{
    private const string QueueName = "tour.bikes";

    public override async Task<ReserveBikesReply> ReserveBikes(
        ReserveBikesRequest request,
        ServerCallContext context)
    {
        // Câu 4: Kiểm tra dữ liệu trước khi gửi thông điệp
        if (string.IsNullOrWhiteSpace(request.TourCode))
        {
            throw new RpcException(new Status(
                StatusCode.InvalidArgument,
                "Ma chuyen khong duoc de trong hoac chi chua khoang trang."));
        }

        if (request.BikeCount < 1)
        {
            throw new RpcException(new Status(
                StatusCode.InvalidArgument,
                "So xe phai lon hon hoac bang 1."));
        }

        // Câu 5: Sinh mã phiếu mới & tạo thông điệp JSON
        var ticketCode = $"BIKE-{Guid.NewGuid().ToString("N")[..8].ToUpper()}";
        var payload = new
        {
            ticketCode,
            tourCode = request.TourCode.Trim(),
            bikeCount = request.BikeCount
        };
        var body = Encoding.UTF8.GetBytes(JsonSerializer.Serialize(payload));

        // Câu 6: Khai báo hàng đợi tour.bikes và gửi qua default exchange
        var factory = new ConnectionFactory { HostName = "localhost" };
        await using var connection = await factory.CreateConnectionAsync(context.CancellationToken);
        await using var channel = await connection.CreateChannelAsync(cancellationToken: context.CancellationToken);

        await channel.QueueDeclareAsync(
            queue: QueueName,
            durable: true,
            exclusive: false,
            autoDelete: false,
            arguments: null,
            cancellationToken: context.CancellationToken);

        var properties = new BasicProperties
        {
            ContentType = "application/json",
            MessageId = ticketCode,
            Persistent = true
        };

        await channel.BasicPublishAsync(
            exchange: string.Empty,
            routingKey: QueueName,
            mandatory: false,
            basicProperties: properties,
            body: body,
            cancellationToken: context.CancellationToken);

        // Chỉ trả phản hồi thành công sau khi thao tác gửi hoàn tất
        return new ReserveBikesReply { TicketCode = ticketCode };
    }
}
