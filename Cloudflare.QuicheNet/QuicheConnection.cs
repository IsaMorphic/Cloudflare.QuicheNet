using Cloudflare.Quiche;
using System.Buffers;
using System.Collections.Concurrent;
using System.Diagnostics.CodeAnalysis;
using System.Net;
using System.Net.Sockets;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using System.Security.Cryptography;
using System.Text;
using System.Threading.Channels;

using static Cloudflare.Quiche.NativeMethods;
using static Cloudflare.QuicheNet.QuicheStream;

namespace Cloudflare.QuicheNet;

public class QuicheConnection : IDisposable
{
    private static (MemoryHandle, int) GetSocketAddress(EndPoint? endPoint)
    {
        Memory<byte>? buf = endPoint?.Serialize().Buffer;
        return buf is null ? default : (buf.Value.Pin(), buf.Value.Length);
    }

    internal static QuicheConnection Accept(Socket socket,
        EndPoint remoteEndPoint, ReadOnlyMemory<byte> initialData,
        QuicheConfig config, byte[]? cid = null)
    {
        EndPoint localEndPoint = socket.LocalEndPoint ?? throw new ArgumentException(
            "Given socket was not bound to a valid local endpoint!", nameof(socket));

        var (local, local_len) = GetSocketAddress(localEndPoint);
        var (remote, remote_len) = GetSocketAddress(remoteEndPoint);

        using (local)
        using (remote)
        {
            byte[] scidBuf = (byte[]?)cid?.Clone() ?? RandomNumberGenerator
                .GetBytes((int)QuicheLibrary.MAX_CONN_ID_LEN);
            unsafe
            {
                fixed (byte* scidPtr = scidBuf)
                {
                    return new(quiche_accept(
                        scidPtr, (nuint)scidBuf.Length, null, 0,
                        (sockaddr*)local.Pointer, (size_t)local_len,
                        (sockaddr*)remote.Pointer, (size_t)remote_len,
                        config.NativePtr),
                        config, socket, remoteEndPoint,
                        initialData, scidBuf);
                }
            }
        }
    }

    public static async Task<QuicheConnection> ConnectAsync(Socket socket, EndPoint remoteEndPoint,
        QuicheConfig config, string? hostname = null, byte[]? cid = null, CancellationToken cancellationToken = default)
    {
        EndPoint localEndPoint = socket.LocalEndPoint ?? throw new ArgumentException(
            "Given socket was not bound to a valid local endpoint!", nameof(socket));

        var (local, local_len) = GetSocketAddress(localEndPoint);
        var (remote, remote_len) = GetSocketAddress(remoteEndPoint);

        using (local)
        using (remote)
        {
            QuicheConnection conn;
            byte[] hostnameBuf = Encoding.UTF8.GetBytes([.. hostname?.ToCharArray() ?? [], '\u0000']);
            byte[] scidBuf = (byte[]?)cid?.Clone() ?? RandomNumberGenerator
                .GetBytes((int)QuicheLibrary.MAX_CONN_ID_LEN);
            unsafe
            {
                fixed (byte* hostnamePtr = hostnameBuf)
                fixed (byte* scidPtr = scidBuf)
                {
                    conn = new(quiche_connect(hostnamePtr,
                        scidPtr, (nuint)scidBuf.Length,
                        (sockaddr*)local.Pointer, (size_t)local_len,
                        (sockaddr*)remote.Pointer, (size_t)remote_len,
                        config.NativePtr),
                        config, socket, remoteEndPoint,
                        ReadOnlyMemory<byte>.Empty, scidBuf);
                }
            }

            await conn.ConnectionEstablishedTask.WaitAsync(cancellationToken);
            return conn;
        }
    }

    private readonly QuicheConfig config;

    private readonly Task? listenTask, recvDgramTask, sendDgramTask;
    private readonly Task recvTask, recvStreamTask, sendTask, sendStreamTask;
    private readonly CancellationTokenSource cts;

    private readonly TaskCompletionSource establishedTcs;
    private readonly ConcurrentDictionary<ulong, QuicheStream> streamMap;
    private readonly Channel<QuicheStream> streamChannel;

    private readonly Channel<byte[]>? dgramSendChannel;
    private readonly Channel<byte[]>? dgramRecvChannel;

    private readonly Socket socket;
    private readonly EndPoint remoteEndPoint;

    private readonly ConcurrentQueue<ReadOnlyMemory<byte>> recvQueue;

    private long nextBidiStreamIdx, nextUniStreamIdx;

    // Completed and replaced whenever there may be something new to do. Loops
    // must take the task before checking for work, or they could miss a change.
    private volatile TaskCompletionSource stateChanged =
        new(TaskCreationOptions.RunContinuationsAsynchronously);

    private readonly byte[] connectionId;
    internal ReadOnlySpan<byte> ConnectionId => connectionId;

    internal unsafe quiche_conn* NativePtr { get; private set; }

    internal Task ConnectionEstablishedTask => establishedTcs.Task;

    public bool IsServer { get; }

    public bool IsClosed
    {
        get
        {
            unsafe
            {
                lock (this)
                {
                    return NativePtr is null || NativePtr->IsClosed();
                }
            }
        }
    }

    public bool IsDraining
    {
        get
        {
            unsafe
            {
                lock (this)
                {
                    return NativePtr is null || NativePtr->IsDraining();
                }
            }
        }
    }

    public long MaxDatagramSize
    {
        get
        {
            unsafe
            {
                lock (this)
                {
                    return NativePtr is null ? 0 : (long)NativePtr->DgramMaxWritableLen();
                }
            }
        }
    }

    private unsafe QuicheConnection(quiche_conn* nativePtr, QuicheConfig config, Socket socket, EndPoint remoteEndPoint, ReadOnlyMemory<byte> initialData, ReadOnlyMemory<byte> connectionId)
    {
        NativePtr = nativePtr;

        IsServer = NativePtr->IsServer();

        this.config = config;

        this.socket = socket;
        this.remoteEndPoint = remoteEndPoint;

        this.connectionId = new byte[QuicheLibrary.MAX_CONN_ID_LEN];
        connectionId.CopyTo(this.connectionId);

        recvQueue = new();

        streamMap = new();
        streamChannel = Channel.CreateUnbounded<QuicheStream>();

        if (config.DatagramOptions.Enabled)
        {
            dgramSendChannel = Channel.CreateBounded<byte[]>(config.DatagramOptions.SendQueueLength);
            dgramRecvChannel = Channel.CreateBounded<byte[]>(config.DatagramOptions.ReceiveQueueLength);
        }

        // Otherwise, the caller of ConnectAsync would run inside of the receive loop.
        establishedTcs = new(TaskCreationOptions.RunContinuationsAsynchronously);

        cts = new();

        recvTask = Task.Run(() => ReceiveAsync(cts.Token));
        sendTask = Task.Run(() => SendAsync(cts.Token));

        if (config.DatagramOptions.Enabled)
        {
            recvDgramTask = Task.Run(() => ReceiveDatagramsAsync(cts.Token));
            sendDgramTask = Task.Run(() => SendDatagramsAsync(cts.Token));
        }

        recvStreamTask = Task.Run(() => ReceiveStreamAsync(cts.Token));
        sendStreamTask = Task.Run(() => SendStreamAsync(cts.Token));

        if (initialData.IsEmpty)
        {
            listenTask = Task.Run(() => ListenAsync(cts.Token));
        }
        else
        {
            EnqueuePacket(initialData);
        }
    }

    internal void NotifyStateChanged() =>
        Interlocked.Exchange(ref stateChanged, new(TaskCreationOptions.RunContinuationsAsynchronously))
            .TrySetResult();

    internal void EnqueuePacket(ReadOnlyMemory<byte> packet)
    {
        recvQueue.Enqueue(packet);
        NotifyStateChanged();
    }

    // These pass pointers to locals, which async methods may keep on the heap.

    internal unsafe long StreamSend(ulong streamId, ReadOnlySpan<byte> data, bool fin)
    {
        lock (this)
        {
            ulong errorCode = 0;
            fixed (byte* bufPtr = data)
            {
                return (long)NativePtr->StreamSend(streamId, bufPtr, (nuint)data.Length, fin, &errorCode);
            }
        }
    }

    private unsafe long StreamRecv(ulong streamId, Span<byte> buffer, out bool finished)
    {
        lock (this)
        {
            bool fin = false;
            ulong errorCode = 0;
            long recvCount;
            fixed (byte* bufPtr = buffer)
            {
                recvCount = (long)NativePtr->StreamRecv(streamId, bufPtr, (nuint)buffer.Length, &fin, &errorCode);
            }
            finished = fin;
            return recvCount;
        }
    }

    private async Task SendAsync(CancellationToken cancellationToken)
    {
        byte[] packetBuf = new byte[QuicheLibrary.MAX_DATAGRAM_LEN];
        bool hasSent = false;

        while (!cancellationToken.IsCancellationRequested)
        {
            cancellationToken.ThrowIfCancellationRequested();
            Task signal = stateChanged.Task;
            if (IsClosed || IsDraining)
            {
                NotifyStateChanged();
                throw new QuicheException(QuicheError.QUICHE_ERR_DONE, "Connection was closed.");
            }

            try
            {
                long resultOrError;
                quiche_send_info sendInfo = default;
                unsafe
                {
                    lock (this)
                    {
                        fixed (byte* pktPtr = packetBuf)
                        {
                            resultOrError = (long)NativePtr->Send(
                                pktPtr, (nuint)packetBuf.Length,
                                (quiche_send_info*)Unsafe.AsPointer(ref sendInfo)
                                );
                        }
                    }
                }

                QuicheException.ThrowIfError((QuicheError)resultOrError);

                if (resultOrError > 0)
                {
                    await socket.SendToAsync(
                        packetBuf.AsMemory(0, (int)resultOrError),
                        SocketFlags.None, remoteEndPoint, cancellationToken);
                    hasSent = true;
                }
            }
            catch (QuicheException ex)
            when (ex.ErrorCode == QuicheError.QUICHE_ERR_DONE)
            {
                if (IsClosed || IsDraining) { throw; }
                if (hasSent)
                {
                    // Sending may have changed the timeout and freed space in the DATAGRAM queue.
                    hasSent = false;
                    NotifyStateChanged();
                }
                await signal.WaitAsync(cancellationToken);
                continue;
            }
            catch (QuicheException ex)
            {
                establishedTcs.TrySetException(ex);
                throw;
            }
            catch (OperationCanceledException)
            {
                establishedTcs.TrySetCanceled(cancellationToken);
                throw;
            }
        }
    }

    private async Task SendDatagramsAsync(CancellationToken cancellationToken)
    {
        byte[] dgramBuf;
        bool waitFlag = false;
        Task signal = stateChanged.Task;
        while (!cancellationToken.IsCancellationRequested)
        {
            cancellationToken.ThrowIfCancellationRequested();
            if (IsClosed || IsDraining)
            {
                throw new QuicheException(QuicheError.QUICHE_ERR_DONE, "Connection was closed.");
            }

            if (waitFlag)
            {
                await signal.WaitAsync(cancellationToken);
            }
            else
            {
                dgramBuf = await dgramSendChannel!.Reader.ReadAsync(cancellationToken);
            }

            signal = stateChanged.Task;
            unsafe
            {
                lock (this)
                {
                    if (NativePtr->IsDgramSendQueueFull())
                    {
                        waitFlag = true;
                    }
                    else
                    {
                        waitFlag = false;
                        fixed (byte* bufPtr = dgramBuf)
                        {
                            QuicheError errorCode = (QuicheError)NativePtr->DgramSend(bufPtr, (size_t)dgramBuf.Length);
                            QuicheException.ThrowIfError(errorCode);
                        }
                    }
                }
            }

            if (!waitFlag)
            {
                NotifyStateChanged();
            }
        }
    }

    private async Task SendStreamAsync(CancellationToken cancellationToken)
    {
        try
        {
            while (true)
            {
                cancellationToken.ThrowIfCancellationRequested();
                Task signal = stateChanged.Task;
                if (IsClosed || IsDraining)
                {
                    throw new QuicheException(QuicheError.QUICHE_ERR_DONE, "Connection was closed.");
                }

                bool hasSent = false;
                if (CanUseStreams)
                {
                    foreach (var (streamId, stream) in streamMap)
                    {
                        hasSent |= stream.TrySend();
                        RemoveIfFinished(streamId, stream);
                    }
                }

                if (hasSent)
                {
                    NotifyStateChanged();
                }
                await signal.WaitAsync(cancellationToken);
            }
        }
        finally
        {
            AbortStreams(isReceiving: false);
        }
    }

    private async Task ReceiveAsync(CancellationToken cancellationToken)
    {
        byte[] packetBuf = new byte[QuicheLibrary.MAX_DATAGRAM_LEN];
        while (!cancellationToken.IsCancellationRequested)
        {
            cancellationToken.ThrowIfCancellationRequested();

            try
            {
                Task signal = stateChanged.Task;
                bool isConnEstablished, hasTimedOut;
                ulong timeoutNs;
                unsafe
                {
                    lock (this)
                    {
                        hasTimedOut = NativePtr->TimeoutAsNanos() == 0;
                        if (hasTimedOut)
                        {
                            NativePtr->OnTimeout();
                        }

                        isConnEstablished = NativePtr->IsEstablished();
                        timeoutNs = NativePtr->TimeoutAsNanos();
                    }
                }

                if (hasTimedOut)
                {
                    NotifyStateChanged();
                }

                if (isConnEstablished)
                {
                    establishedTcs.TrySetResult();
                }

                ReadOnlyMemory<byte> nextPacket;
                if (!recvQueue.TryDequeue(out nextPacket) && !IsClosed && !IsDraining)
                {
                    // Rounded up, so that the timeout has expired by then.
                    TimeSpan timeout = timeoutNs == ulong.MaxValue ? Timeout.InfiniteTimeSpan :
                        TimeSpan.FromMilliseconds(Math.Min(timeoutNs / 1_000_000 + 1, int.MaxValue));
                    await signal.WaitAsync(timeout, cancellationToken)
                        .ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
                    cancellationToken.ThrowIfCancellationRequested();
                    continue;
                }
                else if (IsClosed || IsDraining)
                {
                    throw new QuicheException(QuicheError.QUICHE_ERR_DONE, "Connection was closed.");
                }
                else
                {
                    nextPacket.CopyTo(packetBuf);
                }

                long resultOrError;
                unsafe
                {
                    lock (this)
                    {
                        var (to, to_len) = GetSocketAddress(socket.LocalEndPoint);
                        var (from, from_len) = GetSocketAddress(remoteEndPoint);

                        quiche_recv_info recvInfo = new quiche_recv_info
                        {
                            to = (sockaddr*)to.Pointer,
                            to_len = (size_t)to_len,

                            from = (sockaddr*)from.Pointer,
                            from_len = (size_t)from_len,
                        };

                        using (to)
                        using (from)
                        {
                            fixed (byte* bufPtr = packetBuf)
                            {
                                resultOrError = (long)NativePtr->Recv(
                                    bufPtr, (nuint)nextPacket.Length,
                                    (quiche_recv_info*)Unsafe.AsPointer(ref recvInfo)
                                    );
                            }
                        }
                    }
                }

                NotifyStateChanged();
                QuicheException.ThrowIfError((QuicheError)resultOrError);
            }
            catch (QuicheException ex)
            {
                establishedTcs.TrySetException(ex);
                throw;
            }
            catch (OperationCanceledException)
            {
                establishedTcs.TrySetCanceled(cancellationToken);
                throw;
            }
        }
    }

    private async Task ReceiveDatagramsAsync(CancellationToken cancellationToken)
    {
        byte[]? dgramBuf;
        while (!cancellationToken.IsCancellationRequested)
        {
            cancellationToken.ThrowIfCancellationRequested();
            Task signal = stateChanged.Task;
            if (IsClosed || IsDraining)
            {
                throw new QuicheException(QuicheError.QUICHE_ERR_DONE, "Connection was closed.");
            }

            unsafe
            {
                lock (this)
                {
                    if (NativePtr->DgramRecvQueueLen() == 0)
                    {
                        dgramBuf = null;
                    }
                    else
                    {
                        long dgramBufLen = (long)NativePtr->DgramRecvFrontLen();
                        dgramBuf = new byte[dgramBufLen];
                        fixed (byte* bufPtr = dgramBuf)
                        {
                            QuicheError errorCode = (QuicheError)NativePtr->DgramRecv(bufPtr, (size_t)dgramBuf.Length);
                            QuicheException.ThrowIfError(errorCode);
                        }
                    }
                }
            }

            if (dgramBuf is null)
            {
                await signal.WaitAsync(cancellationToken);
            }
            else
            {
                await dgramRecvChannel!.Writer.WriteAsync(dgramBuf, cancellationToken);
            }
        }
    }

    private async Task ReceiveStreamAsync(CancellationToken cancellationToken)
    {
        byte[] streamBuf = new byte[QuicheLibrary.MAX_BUFFER_LEN];
        try
        {
            while (true)
            {
                cancellationToken.ThrowIfCancellationRequested();
                Task signal = stateChanged.Task;

                // Checked first, so that data received before the close is still delivered.
                bool isClosed = IsClosed || IsDraining;

                long streamIdOrNone = -1;
                if (CanUseStreams)
                {
                    unsafe
                    {
                        lock (this)
                        {
                            streamIdOrNone = NativePtr->StreamReadableNext();
                        }
                    }
                }

                if (streamIdOrNone < 0)
                {
                    if (isClosed)
                    {
                        throw new QuicheException(QuicheError.QUICHE_ERR_DONE, "Connection was closed.");
                    }
                    await signal.WaitAsync(cancellationToken);
                    continue;
                }

                ulong streamId = (ulong)streamIdOrNone;
                QuicheStream stream = GetStream(streamId);

                long recvCount;
                bool streamFinished;
                do
                {
                    recvCount = StreamRecv(streamId, streamBuf, out streamFinished);
                    if (recvCount >= 0)
                    {
                        // Reading may have to raise the flow control limits of the peer.
                        NotifyStateChanged();
                        await stream.ReceiveDataAsync(
                            streamBuf.AsMemory(0, (int)recvCount),
                            streamFinished, isClosed || IsClosed || IsDraining, cancellationToken
                            );
                    }
                    else if ((QuicheError)recvCount != QuicheError.QUICHE_ERR_DONE)
                    {
                        stream.CompleteReceive(new QuicheException(
                            (QuicheError)recvCount, "Failed to receive stream data."));
                    }
                } while (recvCount > 0 && !streamFinished);

                RemoveIfFinished(streamId, stream);
            }
        }
        finally
        {
            AbortStreams(isReceiving: true);
        }
    }

    private bool CanUseStreams
    {
        get
        {
            unsafe
            {
                lock (this)
                {
                    return NativePtr->IsEstablished() || NativePtr->IsInEarlyData();
                }
            }
        }
    }

    private void RemoveIfFinished(ulong streamId, QuicheStream stream)
    {
        if (stream.IsFinished)
        {
            streamMap.TryRemove(streamId, out _);
        }
    }

    // Keeps pending reads and writes from waiting forever on a closed connection.
    private void AbortStreams(bool isReceiving)
    {
        QuicheException error = new(QuicheError.QUICHE_ERR_DONE, "Connection was closed.");
        foreach (QuicheStream stream in streamMap.Values)
        {
            stream.AbortSend(error);
            if (isReceiving)
            {
                stream.CompleteReceive(error);
            }
            else
            {
                stream.CancelPendingReceive();
            }
        }
    }

    private async Task ListenAsync(CancellationToken cancellationToken)
    {
        while (!cancellationToken.IsCancellationRequested)
        {
            cancellationToken.ThrowIfCancellationRequested();

            byte[] packetBuf = new byte[QuicheLibrary.MAX_DATAGRAM_LEN];
            SocketReceiveFromResult result = await socket.ReceiveFromAsync(
                packetBuf, remoteEndPoint, cancellationToken);
            EnqueuePacket(packetBuf.AsMemory(0, result.ReceivedBytes));
        }
    }

    private QuicheStream GetStream(ulong streamId) =>
        streamMap.GetOrAdd(streamId, id =>
        {
            QuicheStream stream = new(this, id);
            if ((id & 1) != 0 ^ IsServer)
            {
                SpinWait.SpinUntil(() => streamChannel.Writer.TryWrite(stream));
            }
            return stream;
        });

    public async Task<QuicheStream> CreateOutboundStreamAsync(Direction direction, CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();

        long streamIdx = direction == Direction.Bidirectional ?
            Interlocked.Increment(ref nextBidiStreamIdx) :
            Interlocked.Increment(ref nextUniStreamIdx);
        ulong streamId = ((ulong)(streamIdx - 1) << 2) | (ulong)direction | Convert.ToUInt64(IsServer);

        // Checked last, as a closed connection no longer completes new streams.
        QuicheStream stream = GetStream(streamId);
        if (IsClosed || IsDraining)
        {
            throw new QuicheException(QuicheError.QUICHE_ERR_DONE, "Connection was closed.");
        }
        return stream;
    }

    public async Task<QuicheStream> AcceptInboundStreamAsync(CancellationToken cancellationToken = default)
    {
        return await streamChannel.Reader.ReadAsync(cancellationToken);
    }

    public bool TryReceiveDatagram([NotNullWhen(true)] out byte[]? dgramBuf)
    {
        if (!config.DatagramOptions.Enabled)
        {
            throw new QuicheException(QuicheError.QUICHE_ERR_INVALID_FRAME, "DATAGRAM frames are not enabled for this connection.");
        }
        else
        {
            return dgramRecvChannel!.Reader.TryRead(out dgramBuf);
        }
    }

    public async Task<byte[]> ReceiveDatagramAsync(CancellationToken cancellationToken = default)
    {
        if (!config.DatagramOptions.Enabled)
        {
            throw new QuicheException(QuicheError.QUICHE_ERR_INVALID_FRAME, "DATAGRAM frames are not enabled for this connection.");
        }
        else
        {
            return await dgramRecvChannel!.Reader.ReadAsync(cancellationToken);
        }
    }

    public bool TrySendDatagram(byte[] dgramBuf)
    {
        if (!config.DatagramOptions.Enabled)
        {
            throw new QuicheException(QuicheError.QUICHE_ERR_INVALID_FRAME, "DATAGRAM frames are not enabled for this connection.");
        }
        else if (MaxDatagramSize > 0 && dgramBuf.Length > MaxDatagramSize)
        {
            throw new ArgumentException($"Provided datagram buffer is too large. Use {nameof(MaxDatagramSize)} to get the maximum datagram size for this instance.", nameof(dgramBuf));
        }
        else
        {
            return dgramSendChannel!.Writer.TryWrite(dgramBuf);
        }
    }

    public async Task SendDatagramAsync(byte[] dgramBuf, CancellationToken cancellationToken = default)
    {
        if (!config.DatagramOptions.Enabled)
        {
            throw new QuicheException(QuicheError.QUICHE_ERR_INVALID_FRAME, "DATAGRAM frames are not enabled for this connection.");
        }
        else if (MaxDatagramSize > 0 && dgramBuf.Length > MaxDatagramSize)
        {
            throw new ArgumentException($"Provided datagram buffer is too large. Use {nameof(MaxDatagramSize)} to get the maximum datagram size for this instance.", nameof(dgramBuf));
        }
        else
        {
            await dgramSendChannel!.Writer.WriteAsync(dgramBuf, cancellationToken);
        }
    }

    public async Task WaitForShutdownAsync(CancellationToken cancellationToken = default)
    {
        Task signal = stateChanged.Task;
        while (!IsClosed && !IsDraining)
        {
            await signal.WaitAsync(cancellationToken);
            signal = stateChanged.Task;
        }
    }

    private bool disposedValue;

    protected virtual void Dispose(bool disposing)
    {
        lock (this)
        {
            if (disposedValue)
            {
                return;
            }
            else
            {
                disposedValue = true;
            }
        }

        if (disposing)
        {
            try
            {
                unsafe
                {
                    lock (this)
                    {
                        byte[] reasonBuf = Encoding.UTF8.GetBytes("Connection was implicitly closed for user initiated disposal.");
                        fixed (byte* reasonPtr = reasonBuf)
                        {
                            int errorResult = NativePtr->Close(true, 0x00, reasonPtr, (size_t)reasonBuf.Length);

                            // Already closed by the peer. The loops below must still be waited for.
                            if ((QuicheError)errorResult != QuicheError.QUICHE_ERR_DONE)
                            {
                                QuicheException.ThrowIfError((QuicheError)errorResult, "Failed to close connection!");
                            }
                        }

                        try
                        {
                            byte[] closePacket = new byte[QuicheLibrary.MAX_DATAGRAM_LEN];
                            for (int i = 0; i < 64; i++)
                            {
                                long packetLen;
                                quiche_send_info closeInfo = default;
                                fixed (byte* packetPtr = closePacket)
                                {
                                    packetLen = (long)NativePtr->Send(
                                        packetPtr, (nuint)closePacket.Length,
                                        (quiche_send_info*)Unsafe.AsPointer(ref closeInfo)
                                        );
                                }

                                if (packetLen <= 0)
                                {
                                    break;
                                }

                                int bytesSent = 0;
                                while (bytesSent < packetLen)
                                {
                                    bytesSent += socket.SendTo(
                                        closePacket, bytesSent, (int)packetLen - bytesSent,
                                        SocketFlags.None, remoteEndPoint
                                        );
                                }
                            }
                        }
                        catch (SocketException)
                        { }
                        catch (ObjectDisposedException)
                        { }
                    }
                }

                cts.Cancel();
                List<Task> tasks = [recvTask, sendTask, recvStreamTask, sendStreamTask];
                if (listenTask is not null) { tasks.Add(listenTask); }
                if (recvDgramTask is not null) { tasks.Add(recvDgramTask); }
                if (sendDgramTask is not null) { tasks.Add(sendDgramTask); }
                Task.WaitAll(tasks.ToArray());
            }
            catch (AggregateException ex)
            when (ex.InnerExceptions.All(x => x is
                QuicheException { ErrorCode: QuicheError.QUICHE_ERR_DONE } or
                OperationCanceledException
                ))
            { }
            catch (QuicheException ex)
            when (ex.ErrorCode == QuicheError.QUICHE_ERR_DONE)
            { }
            finally
            {
                cts.Cancel();
                cts.Dispose();

                recvQueue.Clear();

                // After the close, or their FIN could mark unfinished data as complete.
                foreach (var (_, stream) in streamMap)
                {
                    stream.Dispose();
                }
                streamMap.Clear();
                streamChannel.Writer.Complete();

                dgramRecvChannel?.Writer.Complete();
                dgramSendChannel?.Writer.Complete();
            }
        }

        unsafe
        {
            lock (this)
            {
                if (NativePtr is not null)
                {
                    NativePtr->Free();
                    NativePtr = null;
                }
            }
        }

        NotifyStateChanged();
    }

    ~QuicheConnection()
    {
        Dispose(disposing: false);
    }

    public void Dispose()
    {
        Dispose(disposing: true);
        GC.SuppressFinalize(this);
    }
}
