using System.Security.Cryptography;

namespace Cloudflare.QuicheNet.Tests;

public class LoopbackTests
{
    private static CancellationToken Timeout => new CancellationTokenSource(TimeSpan.FromSeconds(10)).Token;

    private static async Task<byte[]> ReadToEndAsync(QuicheStream stream, CancellationToken cancellationToken)
    {
        using MemoryStream content = new();
        await stream.CopyToAsync(content, cancellationToken);
        return content.ToArray();
    }

    [Theory]
    [InlineData(QuicheStream.Direction.Unidirectional, 0)]
    [InlineData(QuicheStream.Direction.Unidirectional, 14)]
    [InlineData(QuicheStream.Direction.Unidirectional, 2 * 1024 * 1024)]
    [InlineData(QuicheStream.Direction.Bidirectional, 0)]
    [InlineData(QuicheStream.Direction.Bidirectional, 2 * 1024 * 1024)]
    public async Task DisposedStreamDeliversAllDataAndFin(QuicheStream.Direction direction, int length)
    {
        CancellationToken cancellationToken = Timeout;
        using LoopbackPair pair = await LoopbackPair.ConnectAsync(cancellationToken);
        byte[] expected = RandomNumberGenerator.GetBytes(length);

        Task sendTask = Task.Run(async () =>
        {
            using QuicheStream stream = await pair.Client.CreateOutboundStreamAsync(direction, cancellationToken);
            await stream.WriteAsync(expected, cancellationToken);
        }, cancellationToken);

        using QuicheStream inbound = await pair.Server.AcceptInboundStreamAsync(cancellationToken).WaitAsync(cancellationToken);
        byte[] actual = await ReadToEndAsync(inbound, cancellationToken).WaitAsync(cancellationToken);
        await sendTask;

        Assert.Equal(expected, actual);
    }

    [Fact]
    public async Task ReadWaitsForData()
    {
        CancellationToken cancellationToken = Timeout;
        using LoopbackPair pair = await LoopbackPair.ConnectAsync(cancellationToken);
        using QuicheStream outbound = await pair.Client.CreateOutboundStreamAsync(
            QuicheStream.Direction.Bidirectional, cancellationToken);
        await outbound.WriteAsync(new byte[] { 1 }, cancellationToken);
        outbound.Flush();

        using QuicheStream inbound = await pair.Server.AcceptInboundStreamAsync(cancellationToken);
        byte[] buffer = new byte[16];
        Task<int> replyTask = outbound.ReadAsync(buffer, 0, buffer.Length, cancellationToken);
        await Task.Delay(200, cancellationToken);
        Assert.False(replyTask.IsCompleted);

        await inbound.WriteAsync(new byte[] { 2, 3 }, cancellationToken);
        inbound.Flush();
        Assert.Equal(2, await replyTask);
        Assert.Equal([2, 3], buffer[..2]);
    }

    [Fact]
    public async Task StreamsBeyondTheInitialLimitAreDelivered()
    {
        CancellationToken cancellationToken = Timeout;
        using LoopbackPair pair = await LoopbackPair.ConnectAsync(cancellationToken, streamLimit: 4);

        Task sendTask = Task.Run(async () =>
        {
            for (byte i = 0; i < 40; i++)
            {
                using QuicheStream stream = await pair.Client.CreateOutboundStreamAsync(
                    QuicheStream.Direction.Unidirectional, cancellationToken);
                await stream.WriteAsync(new[] { i }, cancellationToken);
            }
        }, cancellationToken);

        List<byte> received = [];
        for (int i = 0; i < 40; i++)
        {
            using QuicheStream stream = await pair.Server.AcceptInboundStreamAsync(cancellationToken);
            received.AddRange(await ReadToEndAsync(stream, cancellationToken));
        }
        await sendTask;

        Assert.Equal(Enumerable.Range(0, 40).Select(x => (byte)x), received.Order());
    }

    [Fact]
    public async Task ClosingTheConnectionFailsPendingReadsAndWrites()
    {
        CancellationToken cancellationToken = Timeout;
        using LoopbackPair pair = await LoopbackPair.ConnectAsync(cancellationToken);
        using QuicheStream stream = await pair.Client.CreateOutboundStreamAsync(
            QuicheStream.Direction.Bidirectional, cancellationToken);

        Task<int> readTask = stream.ReadAsync(new byte[1], 0, 1, cancellationToken);
        // More than what flow control and the buffers take, as nobody reads it.
        Task writeTask = stream.WriteAsync(new byte[4 * 1024 * 1024], 0, 4 * 1024 * 1024, cancellationToken);
        await pair.Server.AcceptInboundStreamAsync(cancellationToken);
        pair.Server.Dispose();

        await Assert.ThrowsAsync<QuicheException>(() => readTask);
        await Assert.ThrowsAsync<QuicheException>(() => writeTask);
        await pair.Client.WaitForShutdownAsync(cancellationToken);
    }

    [Fact]
    public async Task ClosingTheConnectionFailsPendingReadsBehindAnUnreadStream()
    {
        CancellationToken cancellationToken = Timeout;
        using LoopbackPair pair = await LoopbackPair.ConnectAsync(cancellationToken);
        using QuicheStream idle = await pair.Client.CreateOutboundStreamAsync(
            QuicheStream.Direction.Bidirectional, cancellationToken);
        Task<int> readTask = idle.ReadAsync(new byte[1], 0, 1, cancellationToken);

        using QuicheStream unread = await pair.Server.CreateOutboundStreamAsync(
            QuicheStream.Direction.Unidirectional, cancellationToken);
        await unread.WriteAsync(new byte[200 * 1024], cancellationToken);
        await pair.Client.AcceptInboundStreamAsync(cancellationToken);
        await Task.Delay(200, cancellationToken);
        pair.Server.Dispose();

        await Assert.ThrowsAsync<QuicheException>(() => readTask);
    }

    [Fact]
    public async Task DisposingAfterThePeerClosedWithUnreadDataIsSafe()
    {
        CancellationToken cancellationToken = Timeout;
        for (int i = 0; i < 20; i++)
        {
            using LoopbackPair pair = await LoopbackPair.ConnectAsync(cancellationToken);
            using QuicheStream unread = await pair.Server.CreateOutboundStreamAsync(
                QuicheStream.Direction.Unidirectional, cancellationToken);
            await unread.WriteAsync(new byte[200 * 1024], cancellationToken);
            await pair.Client.AcceptInboundStreamAsync(cancellationToken);
            pair.Server.Dispose();
            await pair.Client.WaitForShutdownAsync(cancellationToken);
            pair.Client.Dispose();
        }
    }

    [Fact]
    public async Task ReplyCanBeReadAfterCompletingWrites()
    {
        CancellationToken cancellationToken = Timeout;
        using LoopbackPair pair = await LoopbackPair.ConnectAsync(cancellationToken);
        using QuicheStream outbound = await pair.Client.CreateOutboundStreamAsync(
            QuicheStream.Direction.Bidirectional, cancellationToken);
        await outbound.WriteAsync(new byte[] { 1, 2 }, cancellationToken);
        outbound.CompleteWrites();

        using (QuicheStream inbound = await pair.Server.AcceptInboundStreamAsync(cancellationToken))
        {
            Assert.Equal([1, 2], await ReadToEndAsync(inbound, cancellationToken));
            await inbound.WriteAsync(new byte[] { 3 }, cancellationToken);
        }
        Assert.Equal([3], await ReadToEndAsync(outbound, cancellationToken));
    }

    [Fact]
    public async Task ConnectFailsWhenTheHandshakeIsRefused()
    {
        await Assert.ThrowsAsync<QuicheException>(
            () => LoopbackPair.ConnectAsync(Timeout, clientProtocol: "other"));
    }

    [Fact]
    public async Task DatagramsAreDeliveredBothWays()
    {
        CancellationToken cancellationToken = Timeout;
        using LoopbackPair pair = await LoopbackPair.ConnectAsync(cancellationToken);

        await pair.Client.SendDatagramAsync([1, 2], cancellationToken);
        Assert.Equal([1, 2], await pair.Server.ReceiveDatagramAsync(cancellationToken));
        await pair.Server.SendDatagramAsync([3], cancellationToken);
        Assert.Equal([3], await pair.Client.ReceiveDatagramAsync(cancellationToken));
    }

    [Theory]
    [InlineData(0)]
    [InlineData(1)]
    [InlineData(2)]
    [InlineData(3)]
    [InlineData(4)]
    public async Task CongestionControlAlgorithmsConnect(int algorithm)
    {
        using LoopbackPair pair = await LoopbackPair.ConnectAsync(Timeout, (QuicheCcAlgorithm)algorithm);
        Assert.False(pair.Client.IsClosed);
    }

    [Fact]
    public void UnknownCongestionControlAlgorithmIsRejected()
    {
        using QuicheConfig config = new();
        Assert.Throws<ArgumentOutOfRangeException>(() => config.CcAlgorithm = (QuicheCcAlgorithm)5);
    }
}
