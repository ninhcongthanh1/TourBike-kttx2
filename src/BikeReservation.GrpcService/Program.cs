using BikeReservation.GrpcService.Services;

var builder = WebApplication.CreateBuilder(args);
builder.Services.AddGrpc();

var app = builder.Build();
app.MapGrpcService<BikeReservationService>();
app.MapGet("/", () => "BikeReservation.GrpcService dang chay qua HTTP/2.");
app.Run();
