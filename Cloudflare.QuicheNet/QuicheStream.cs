using System.Buffers;
using System.IO.Pipelines;

namespace Cloudflare.QuicheNet
{
    public class QuicheStream : Stream
    {
        public enum Shutdown
        {
            Read = 0,
            Write = 1,
        }

        public enum Direction
        {
            Bidirectional = 0x0,
            Unidirectional = 0x2,
        }

        private readonly Pipe? recvPipe, sendPipe;

        private readonly QuicheConnection conn;

        private readonly ulong streamId;

        private volatile bool disposedValue;

        private Exception? receiveError;

        // Whether nothing is left to exchange with quiche in each direction.
        private volatile bool receiveFinished, sendFinished;

        public override bool CanRead => recvPipe is not null;

        public override bool CanWrite => sendPipe is not null;

        public override bool CanSeek => false;

        public override long Position
        {
            get => throw new NotSupportedException("This stream cannot be seeked.");
            set => throw new NotSupportedException("This stream cannot be seeked.");
        }

        public override long Length => throw new NotSupportedException("This stream cannot have its length set or changed.");

        internal bool IsFinished => receiveFinished && sendFinished;

        internal QuicheStream(QuicheConnection conn, ulong streamId)
        {
            this.conn = conn;
            this.streamId = streamId;

            bool isPeerInitiated = ((streamId & 1) == 0) ^ conn.IsServer;
            bool isBidirectional = (streamId & 2) == 0;

            if (!isPeerInitiated || isBidirectional)
            {
                recvPipe = new Pipe();
            }

            if (isPeerInitiated || isBidirectional)
            {
                sendPipe = new Pipe();
            }

            receiveFinished = recvPipe is null;
            sendFinished = sendPipe is null;
        }

        internal async Task ReceiveDataAsync(ReadOnlyMemory<byte> bufIn, bool finished, bool isClosed, CancellationToken cancellationToken)
        {
            if (recvPipe is null)
            {
                throw new NotSupportedException();
            }

            ValueTask<FlushResult> flushTask = default;
            lock (recvPipe)
            {
                // Data that arrives after disposal is dropped.
                if (!disposedValue && !bufIn.IsEmpty)
                {
                    recvPipe.Writer.Write(bufIn.Span);
                    flushTask = recvPipe.Writer.FlushAsync(cancellationToken);
                    if (isClosed)
                    {
                        // What is left is bounded, and waiting for this reader would block the others.
                        recvPipe.Writer.CancelPendingFlush();
                    }
                }
            }
            await flushTask;

            if (finished)
            {
                CompleteReceive(null);
            }
        }

        internal void CancelPendingReceive() => recvPipe?.Writer.CancelPendingFlush();

        internal void CompleteReceive(Exception? error)
        {
            if (recvPipe is null)
            {
                return;
            }

            lock (recvPipe)
            {
                if (!receiveFinished)
                {
                    // Not passed to the pipe, which would throw it before
                    // returning the data that is still buffered.
                    receiveError = error;
                    receiveFinished = true;
                    recvPipe.Writer.Complete();
                }
            }
        }

        // Hands buffered data to quiche, and the FIN once writing is completed.
        // Returns whether anything was accepted.
        internal bool TrySend()
        {
            if (sendPipe is null)
            {
                return false;
            }

            bool hasSent = false;
            lock (sendPipe)
            {
                while (!sendFinished && sendPipe.Reader.TryRead(out ReadResult result))
                {
                    ReadOnlySpan<byte> chunk = new SequenceReader<byte>(result.Buffer).UnreadSpan;
                    bool fin = result.IsCompleted && chunk.Length == result.Buffer.Length;
                    if (chunk.IsEmpty && !fin)
                    {
                        sendPipe.Reader.AdvanceTo(result.Buffer.End);
                        break;
                    }

                    long sentOrError = conn.StreamSend(streamId, chunk, fin);
                    if (sentOrError < 0)
                    {
                        sendPipe.Reader.AdvanceTo(result.Buffer.Start);

                        // Both clear up once the peer acknowledges data or raises its limits.
                        QuicheError errorCode = (QuicheError)sentOrError;
                        if (errorCode is not (QuicheError.QUICHE_ERR_DONE or QuicheError.QUICHE_ERR_STREAM_LIMIT))
                        {
                            AbortSend(new QuicheException(errorCode, "Failed to send stream data."));
                        }
                        break;
                    }

                    hasSent = true;
                    bool isFinSent = fin && sentOrError == chunk.Length;
                    sendPipe.Reader.AdvanceTo(result.Buffer.GetPosition(sentOrError));
                    if (isFinSent)
                    {
                        AbortSend(null);
                    }
                }
            }
            return hasSent;
        }

        // Pending and later writes throw the given error.
        internal void AbortSend(Exception? error)
        {
            if (sendPipe is null)
            {
                return;
            }

            lock (sendPipe)
            {
                if (!sendFinished)
                {
                    sendFinished = true;
                    sendPipe.Reader.Complete(error);
                }
            }
        }

        // Written data is handed to the connection right away.
        public override void Flush() { }

        // Waits until data is available, and returns 0 only at the end of the stream.
        public override int Read(byte[] buffer, int offset, int count) =>
            ReadAsync(buffer.AsMemory(offset, count)).AsTask().GetAwaiter().GetResult();

        public override Task<int> ReadAsync(byte[] buffer, int offset, int count, CancellationToken cancellationToken) =>
            ReadAsync(buffer.AsMemory(offset, count), cancellationToken).AsTask();

        public override async ValueTask<int> ReadAsync(Memory<byte> buffer, CancellationToken cancellationToken = default)
        {
            if (recvPipe is null)
            {
                throw new NotSupportedException("This stream is not readable.");
            }

            if (buffer.IsEmpty)
            {
                return 0;
            }

            ReadResult result = await recvPipe.Reader.ReadAsync(cancellationToken).ConfigureAwait(false);

            int bytesRead = (int)Math.Min(result.Buffer.Length, buffer.Length);
            result.Buffer.Slice(0, bytesRead).CopyTo(buffer.Span);
            recvPipe.Reader.AdvanceTo(result.Buffer.GetPosition(bytesRead));

            if (bytesRead == 0 && receiveError is not null)
            {
                throw receiveError;
            }

            return bytesRead;
        }

        public override void Write(byte[] buffer, int offset, int count) =>
            WriteAsync(buffer.AsMemory(offset, count)).AsTask().GetAwaiter().GetResult();

        public override Task WriteAsync(byte[] buffer, int offset, int count, CancellationToken cancellationToken) =>
            WriteAsync(buffer.AsMemory(offset, count), cancellationToken).AsTask();

        public override async ValueTask WriteAsync(ReadOnlyMemory<byte> buffer, CancellationToken cancellationToken = default)
        {
            if (sendPipe is null)
            {
                throw new NotSupportedException("This stream is not writable.");
            }

            // Only completes once enough buffered data was sent, so notify first.
            ValueTask<FlushResult> flushTask = sendPipe.Writer.WriteAsync(buffer, cancellationToken);
            conn.NotifyStateChanged();
            await flushTask.ConfigureAwait(false);
        }

        /// <summary>
        /// Ends the sending side once all written data is sent. The stream can still be read.
        /// </summary>
        public void CompleteWrites()
        {
            if (sendPipe is null)
            {
                throw new NotSupportedException("This stream is not writable.");
            }

            sendPipe.Writer.Complete();
            conn.NotifyStateChanged();
        }

        public override long Seek(long offset, SeekOrigin origin) =>
            throw new NotSupportedException("This stream cannot be seeked.");

        public override void SetLength(long value) =>
            throw new NotSupportedException("This stream cannot have its length set or changed.");

        protected override void Dispose(bool disposing)
        {
            if (!disposedValue)
            {
                disposedValue = true;

                if (disposing)
                {
                    if (recvPipe is not null)
                    {
                        lock (recvPipe)
                        {
                            recvPipe.Writer.CancelPendingFlush();
                            recvPipe.Writer.Complete();
                        }
                    }

                    if (sendPipe is not null)
                    {
                        sendPipe.Writer.Complete();
                        conn.NotifyStateChanged();
                    }
                }
            }

            base.Dispose(disposing);
        }
    }
}
