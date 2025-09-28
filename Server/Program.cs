using System.Net;
using System.Net.Sockets;
using System.Text;
using System.Text.Json;

namespace AsyncSocketsDemo.Server;

class Program
{
    private const int TCP_PORT = 27015;
    private const int UDP_PORT = 27016;

    static async Task Main()
    {
        Console.OutputEncoding = Encoding.UTF8;
        Console.Title = "SERVER";

        Console.WriteLine("Запуск TCP і UDP серверів");
        var cts = new CancellationTokenSource();

        var tcpTask = TcpServer.RunAsync(IPAddress.Loopback, TCP_PORT, cts.Token);
        var udpTask = UdpTimeServer.RunAsync(IPAddress.Loopback, UDP_PORT, cts.Token);

        Console.WriteLine($"TCP: {IPAddress.Loopback}:{TCP_PORT}");
        Console.WriteLine($"UDP: {IPAddress.Loopback}:{UDP_PORT}");
        Console.WriteLine("Ctrl+C для зупинки.");

        Console.CancelKeyPress += (s, e) => { e.Cancel = true; cts.Cancel(); };

        await Task.WhenAll(tcpTask, udpTask);
    }
}

static class TcpServer
{
    public static async Task RunAsync(IPAddress ip, int port, CancellationToken ct)
    {
        var listener = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp);
        listener.Bind(new IPEndPoint(ip, port));
        listener.Listen(100);

        Console.WriteLine("TCP-сервер слухає");

        try
        {
            while (!ct.IsCancellationRequested)
            {
                var client = await listener.AcceptAsync(ct);
                _ = HandClient(client, ct); 
            }
        }
        catch (OperationCanceledException) { }
        finally
        {
            listener.Close();
        }
    }
    private static async Task HandClient(Socket client, CancellationToken ct)
    {
        Console.WriteLine($"Підключився клієнт: {client.RemoteEndPoint}");
        using (client)
        {
            var router = new RequestRouter();
            var sb = new StringBuilder();
            var buf = new byte[2048];

            try
            {
                while (!ct.IsCancellationRequested)
                {
                    int n = await client.ReceiveAsync(buf, SocketFlags.None, ct);
                    if (n <= 0) break;

                    sb.Append(Encoding.UTF8.GetString(buf, 0, n));
                    while (true)
                    {
                        var text = sb.ToString();
                        var idx = text.IndexOf('\n');
                        if (idx < 0) break;

                        var line = text[..idx].Trim();
                        sb.Remove(0, idx + 1);
                        if (line.Length == 0) continue;

                        if (line.Equals("QUIT", StringComparison.OrdinalIgnoreCase))
                        {
                            await SendLineAsync(client, "BYE");
                            return;
                        }
                        var (tag, payload) = await router.HandleAsync(line);
                        await SendLineAsync(client, $"{tag}: {payload}");
                    }
                }
            }
            catch (OperationCanceledException) { }
            catch (Exception ex)
            {
                await SafeSendLineAsync(client, $"ERROR: {ex.Message}");
            }
            finally
            {
                Console.WriteLine($"Клієнт відключився: {client.RemoteEndPoint}");
            }
        }
    }

    private static Task SendLineAsync(Socket s, string line)
    {
        var data = Encoding.UTF8.GetBytes(line + "\n");
        return s.SendAsync(new ArraySegment<byte>(data), SocketFlags.None);
    }

    private static async Task SafeSendLineAsync(Socket s, string line)
    {
        try { await SendLineAsync(s, line); } catch { }
    }
}

static class UdpTimeServer
{
    public static async Task RunAsync(IPAddress ip, int port, CancellationToken ct)
    {
        var sock = new Socket(AddressFamily.InterNetwork, SocketType.Dgram, ProtocolType.Udp);
        sock.Bind(new IPEndPoint(ip, port));
        Console.WriteLine("UDP-сервер (TIME?) слухає...");

        var buf = new byte[512];

        try
        {
            while (!ct.IsCancellationRequested)
            {
                EndPoint remote = new IPEndPoint(IPAddress.Any, 0);
                var res = await sock.ReceiveFromAsync(buf, SocketFlags.None, remote, ct);
                var req = Encoding.UTF8.GetString(buf, 0, res.ReceivedBytes).Trim();

                if (string.Equals(req, "TIME?", StringComparison.OrdinalIgnoreCase))
                {
                    var now = DateTime.Now;
                    var msg = $"TIME {now:HH:mm:ss.fff} ({TimeZoneInfo.Local.StandardName})";
                    await sock.SendToAsync(Encoding.UTF8.GetBytes(msg), SocketFlags.None, res.RemoteEndPoint, ct);
                }
                else
                {
                    await sock.SendToAsync(Encoding.UTF8.GetBytes("UNKNOWN"), SocketFlags.None, res.RemoteEndPoint, ct);
                }
            }
        }
        catch (OperationCanceledException) { }
        finally
        {
            sock.Close();
        }
    }
}

sealed class RequestRouter
{
    private static readonly HttpClient http = new()
    {
        Timeout = TimeSpan.FromSeconds(10)
    };

    public async Task<(string tag, string payload)> HandleAsync(string line)
    {
        if (string.IsNullOrWhiteSpace(line)) return ("EMPTY", "Команда порожня");

        var parts = line.Trim().Split(' ', 2, StringSplitOptions.RemoveEmptyEntries);
        var cmd = parts[0].ToUpperInvariant();

        try
        {
            switch (cmd)
            {
                case "TIME":
                    return ("TIME", $"{DateTime.Now:HH:mm:ss.fff} ({TimeZoneInfo.Local.StandardName})");

                case "DATE":
                    return ("DATE", $"{DateTime.Today:yyyy-MM-dd}");

                case "EUR":
                    {
                        var url = "https://api.exchangerate.host/latest?base=EUR&symbols=USD,UAH";
                        var json = await http.GetStringAsync(url);
                        using var doc = JsonDocument.Parse(json);
                        var rates = doc.RootElement.GetProperty("rates");
                        var usd = rates.GetProperty("USD").GetDecimal();
                        var uah = rates.GetProperty("UAH").GetDecimal();
                        return ("EUR", $"1 EUR = {usd:F4} USD; {uah:F4} UAH");
                    }

                case "BTC":
                    {
                        var url = "https://api.coingecko.com/api/v3/simple/price?ids=bitcoin&vs_currencies=usd,eur,uah";
                        var json = await http.GetStringAsync(url);
                        using var doc = JsonDocument.Parse(json);
                        var btc = doc.RootElement.GetProperty("bitcoin");
                        var usd = btc.GetProperty("usd").GetDecimal();
                        var eur = btc.GetProperty("eur").GetDecimal();
                        var uah = btc.GetProperty("uah").GetDecimal();
                        return ("BTC", $"BTC = {usd:N2} USD; {eur:N2} EUR; {uah:N2} UAH");
                    }

                case "WEATHER":
                    {
                        if (parts.Length < 2) return ("WEATHER", "Вкажи місто: WEATHER <City>");
                        var city = parts[1].Trim();

                        var url = $"https://wttr.in/{Uri.EscapeDataString(city)}?format=j1";
                        var json = await http.GetStringAsync(url);
                        using var doc = JsonDocument.Parse(json);
                        var current = doc.RootElement.GetProperty("current_condition")[0];
                        var tempC = current.GetProperty("temp_C").GetString();
                        var desc = current.GetProperty("weatherDesc")[0].GetProperty("value").GetString();
                        var feels = current.GetProperty("FeelsLikeC").GetString();
                        return ("WEATHER", $"{city}: {tempC}°C (відчувається {feels}°C), {desc}");
                    }

                default:
                    return ("ERROR", $"Невідома команда: {cmd}");
            }
        }
        catch (Exception ex)
        {
            return ("ERROR", ex.Message);
        }
    }
}
