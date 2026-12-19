using System.Net;
using System.Net.Sockets;
using System.Security.Cryptography;
using System.Security.Cryptography.X509Certificates;

namespace Cloudflare.QuicheNet.Tests;

// A client and a server connected over loopback UDP.
internal sealed class LoopbackPair : IDisposable
{
    private readonly Socket serverSocket = Bind(), clientSocket = Bind();
    private readonly QuicheConfig serverConfig, clientConfig;
    private readonly CancellationTokenSource listenCts = new();
    private QuicheListener? listener;

    public QuicheConnection Client { get; private set; } = null!;
    public QuicheConnection Server { get; private set; } = null!;

    private LoopbackPair(QuicheCcAlgorithm algorithm, int streamLimit, string clientProtocol)
    {
        serverConfig = CreateConfig(algorithm, streamLimit);
        clientConfig = CreateConfig(algorithm, streamLimit);
        clientConfig.ApplicationProtocols = [clientProtocol];

        string directory = Directory.CreateTempSubdirectory("quichenet").FullName;
        try
        {
            using RSA key = RSA.Create(2048);
            CertificateRequest request = new("CN=localhost", key, HashAlgorithmName.SHA256, RSASignaturePadding.Pkcs1);
            using X509Certificate2 certificate = request.CreateSelfSigned(
                DateTimeOffset.UtcNow.AddDays(-1), DateTimeOffset.UtcNow.AddDays(1));

            string certPath = Path.Combine(directory, "cert.pem"), keyPath = Path.Combine(directory, "key.pem");
            File.WriteAllText(certPath, certificate.ExportCertificatePem());
            File.WriteAllText(keyPath, key.ExportPkcs8PrivateKeyPem());
            serverConfig.LoadCertificateChainFromPemFile(certPath);
            serverConfig.LoadPrivateKeyFromPemFile(keyPath);
        }
        finally
        {
            Directory.Delete(directory, recursive: true);
        }
    }

    public static async Task<LoopbackPair> ConnectAsync(CancellationToken cancellationToken,
        QuicheCcAlgorithm algorithm = QuicheCcAlgorithm.QUICHE_CC_CUBIC, int streamLimit = 16, string clientProtocol = "test")
    {
        LoopbackPair pair = new(algorithm, streamLimit, clientProtocol);
        pair.listener = new QuicheListener(pair.serverSocket, pair.serverConfig);
        _ = pair.listener.ListenAsync(pair.listenCts.Token);

        Task<QuicheConnection> acceptTask = pair.listener.AcceptAsync(cancellationToken);
        pair.Client = await QuicheConnection.ConnectAsync(pair.clientSocket, pair.serverSocket.LocalEndPoint!,
            pair.clientConfig, "localhost", cancellationToken: cancellationToken);
        pair.Server = await acceptTask;
        return pair;
    }

    private static Socket Bind()
    {
        Socket socket = new(AddressFamily.InterNetwork, SocketType.Dgram, ProtocolType.Udp);
        socket.Bind(new IPEndPoint(IPAddress.Loopback, 0));
        return socket;
    }

    private static QuicheConfig CreateConfig(QuicheCcAlgorithm algorithm, int streamLimit) => new()
    {
        ApplicationProtocols = ["test"],
        CcAlgorithm = algorithm,
        MaxIdleTimeout = 30_000,
        MaxInitialBidiStreams = streamLimit,
        MaxInitialUniStreams = streamLimit,
        MaxInitialDataSize = 1024 * 1024,
        MaxInitialLocalBidiStreamDataSize = 256 * 1024,
        MaxInitialRemoteBidiStreamDataSize = 256 * 1024,
        MaxInitialUniStreamDataSize = 256 * 1024,
        DatagramOptions = new DatagramOptions { Enabled = true, SendQueueLength = 64, ReceiveQueueLength = 64 },
    };

    public void Dispose()
    {
        Client?.Dispose();
        Server?.Dispose();
        listenCts.Cancel();
        listener?.Dispose();
        clientSocket.Dispose();
        serverSocket.Dispose();
        clientConfig.Dispose();
        serverConfig.Dispose();
    }
}
