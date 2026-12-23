using BikeReservation.Grpc;
using Grpc.Core;
using Grpc.Net.Client;

if (args.Length < 2 || !int.TryParse(args[1], out var bikeCount))
{
    Console.WriteLine("Cach dung: dotnet run --project src/BikeReservation.Client -- <ma_chuyen> <so_xe>");
    return;
}

var tourCode = args[0];
var serverUrl = Environment.GetEnvironmentVariable("GRPC_SERVER_URL") ?? "http://localhost:5101";

using var channel = GrpcChannel.ForAddress(serverUrl);
var client = new BikeReservationService.BikeReservationServiceClient(channel);

try
{
    // Câu 9: Đặt deadline 3 giây
    var reply = await client.ReserveBikesAsync(
        new ReserveBikesRequest
        {
            TourCode = tourCode,
            BikeCount = bikeCount
        },
        deadline: DateTime.UtcNow.AddSeconds(3));

    Console.WriteLine($"Dat xe thanh cong! Ma phieu: {reply.TicketCode}");
}
catch (RpcException ex) when (ex.StatusCode == StatusCode.DeadlineExceeded)
{
    Console.WriteLine($"[LOI HET HAN] Yeu cau vuot qua thoi han 3 giay: {ex.Status.Detail}");
}
catch (RpcException ex) when (ex.StatusCode == StatusCode.InvalidArgument)
{
    Console.WriteLine($"[LOI DU LIEU] Du lieu khong hop le: {ex.Status.Detail}");
}
catch (RpcException ex)
{
    Console.WriteLine($"[LOI gRPC] {ex.StatusCode}: {ex.Status.Detail}");
}
