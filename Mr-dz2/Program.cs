using System.Diagnostics;
using System.Net;
using System.Net.Sockets;
using System.Text;

namespace AsyncSocketsDemo.Client;

class Program
{
    private const int TCP_PORT = 27015;
    private const int UDP_PORT = 27016;

    static async Task Main()
    {
        Console.OutputEncoding = Encoding.UTF8;
        Console.Title = "CLIENT";

        var serverEndPoint = new IPEndPoint(IPAddress.Loopback, TCP_PORT);

        var sock = await Trysyn(serverEndPoint, TimeSpan.FromSeconds(1));

        if (sock is null)
        {
            Console.WriteLine("Сервер не доступний. Запускаю Server.exe...");
            TrSrverExe();

            for (int i = 0; i < 10 && sock is null; i++)
            {
                await Task.Delay(700);
                sock = await Trysyn(serverEndPoint, TimeSpan.FromMilliseconds(800));
            }
        }

        if (sock is null)
        {
            Console.WriteLine("Не вдалося підключитися до сервера.=");
            return;
        }

        Console.WriteLine("Підключено до сервера.");
        using (sock)
        {
            var cts = new CancellationTokenSource();
            var recvTask = Task.Run(() => ReceiveLoopAsync(sock, cts.Token));

            while (true)
            {
                ShowMenu();
                Console.Write("> ");
                var input = Console.ReadLine()?.Trim();

                if (string.IsNullOrWhiteSpace(input)) continue;
                if (input.Equals("exit", StringComparison.OrdinalIgnoreCase))
                {
                    await SendLineAsync(sock, "QUIT");
                    break;
                }

                switch (input)
                {
                    case "1": await SendLineAsync(sock, "DATE"); break;
                    case "2": await SendLineAsync(sock, "TIME"); break;
                    case "3":
                        Console.Write("Місто: ");
                        var city = Console.ReadLine() ?? "Kyiv";
                        await SendLineAsync(sock, $"WEATHER {city}");
                        break;
                    case "4": await SendLineAsync(sock, "EUR"); break;
                    case "5": await SendLineAsync(sock, "BTC"); break;
                    case "6": await UdpTimeDemoAsync(); break;
                    default:
                        await SendLineAsync(sock, input);
                        break;
                }
            }

            cts.Cancel();
            try { await recvTask; } catch { }
        }

        Console.WriteLine("З'єднання закрито.");
    }

    static void ShowMenu()
    {
        Console.WriteLine();
        Console.WriteLine("=== Меню ===");
        Console.WriteLine("1) DATE");
        Console.WriteLine("2) TIME");
        Console.WriteLine("3) WEATHER <місто>");
        Console.WriteLine("4) EUR (USD/UAH)");
        Console.WriteLine("5) BTC (USD/EUR/UAH)");
        Console.WriteLine("6) UDP TIME? (демонстрація дейтаграм)");
        Console.WriteLine("exit) Вихід");
    }

    static async Task ReceiveLoopAsync(Socket s, CancellationToken ct)
    {
        var sb = new StringBuilder();
        var buf = new byte[2048];

        try
        {
            while (!ct.IsCancellationRequested)
            {
                int n = await s.ReceiveAsync(buf, SocketFlags.None, ct);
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
                    Console.Title = line.Length > 60 ? line[..60] : line;
                    Console.WriteLine($"[SERVER] {line}");
                }
            }
        }
        catch (OperationCanceledException) { }
        catch (Exception ex)
        {
            Console.WriteLine($"Помилка отримання: {ex.Message}");
        }
    }

    static Task SendLineAsync(Socket s, string line)
    {
        var data = Encoding.UTF8.GetBytes(line + "\n");
        return s.SendAsync(new ArraySegment<byte>(data), SocketFlags.None);
    }

    static async Task<Socket?> Trysyn(IPEndPoint ep, TimeSpan timeout)
    {
        var s = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp);
        try
        {
            using var cts = new CancellationTokenSource(timeout);
            await s.ConnectAsync(ep, cts.Token);
            return s;
        }
        catch
        {
            try { s.Close(); } catch { }
            return null;
        }
    }

    static void TrSrverExe()
    {
        try
        {
            var psi = new ProcessStartInfo
            {
                FileName = "Server.exe",
                UseShellExecute = true,
                WorkingDirectory = AppContext.BaseDirectory
            };
            Process.Start(psi);
        }
        catch (Exception ex)
        {
            Console.WriteLine($"Не вдалося запустити Server.exe: {ex.Message}");
        }
    }

    static async Task UdpTimeDemoAsync()
    {
        try
        {
            var sock = new Socket(AddressFamily.InterNetwork, SocketType.Dgram, ProtocolType.Udp);
            sock.ReceiveTimeout = 2000;
            var ep = new IPEndPoint(IPAddress.Loopback, UDP_PORT);

            var req = Encoding.UTF8.GetBytes("TIME?");
            await sock.SendToAsync(req, SocketFlags.None, ep);

            var buf = new byte[512];
            EndPoint remote = new IPEndPoint(IPAddress.Any, 0);
            var res = await sock.ReceiveFromAsync(buf, SocketFlags.None, remote);
            var ans = Encoding.UTF8.GetString(buf, 0, res.ReceivedBytes);

            Console.WriteLine($"[UDP] {ans}");
            sock.Close();
        }
        catch (Exception ex)
        {
            Console.WriteLine($"[UDP] Помилка: {ex.Message}");
        }
    }
}
