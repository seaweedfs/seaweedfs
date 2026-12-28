package seaweedfs.client;

// based on org.apache.hadoop.fs.azurebfs.services.AbfsInputStream

import io.grpc.StatusRuntimeException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.EOFException;
import java.io.FileNotFoundException;
import java.io.IOException;
import java.io.InputStream;
import java.nio.ByteBuffer;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

public class SeaweedInputStream extends InputStream {

    private static final Logger LOG = LoggerFactory.getLogger(SeaweedInputStream.class);
    private static final IOException EXCEPTION_STREAM_IS_CLOSED = new IOException("Stream is closed!");

    private final FilerClient filerClient;
    private final String path;
    private final List<SeaweedRead.VisibleInterval> visibleIntervalList;
    private final long contentLength;
    private FilerProto.Entry entry;

    private long position = 0; // cursor of the file

    private volatile boolean closed = false;

    // Where the last positioned reads end. One that starts there is taken for one of many in order.
    private final Map<Long, Boolean> readEnds = Collections.synchronizedMap(new LinkedHashMap<Long, Boolean>() {
        @Override
        protected boolean removeEldestEntry(Map.Entry<Long, Boolean> eldest) {
            return size() > 64;
        }
    });

    public SeaweedInputStream(
            final FilerClient filerClient,
            final String fullpath) throws IOException {
        this.path = fullpath;
        this.filerClient = filerClient;
        try {
            this.entry = filerClient.lookupEntry(
                    SeaweedOutputStream.getParentDirectory(fullpath),
                    SeaweedOutputStream.getFileName(fullpath));
        } catch (StatusRuntimeException e) {
            throw new IOException("Failed to look up " + fullpath + ": " + e.getMessage(), e);
        }
        if (entry == null) {
            throw new FileNotFoundException();
        }

        if (RemoteUtil.isInRemoteOnly(entry)) {
            entry = RemoteUtil.downloadRemoteEntry(filerClient, fullpath, entry);
        }

        this.contentLength = SeaweedRead.fileSize(entry);
        this.visibleIntervalList = SeaweedRead.nonOverlappingVisibleIntervals(filerClient, entry.getChunksList());

        LOG.debug("new path:{} entry:{} visibleIntervalList:{}", path, entry, visibleIntervalList);

    }

    public SeaweedInputStream(
            final FilerClient filerClient,
            final String path,
            final FilerProto.Entry entry) throws IOException {
        this.filerClient = filerClient;
        this.path = path;
        this.entry = entry;

        if (RemoteUtil.isInRemoteOnly(entry)) {
            this.entry = RemoteUtil.downloadRemoteEntry(filerClient, path, entry);
        }

        this.contentLength = SeaweedRead.fileSize(this.entry);
        this.visibleIntervalList = SeaweedRead.nonOverlappingVisibleIntervals(filerClient, this.entry.getChunksList());

        LOG.debug("new path:{} entry:{} visibleIntervalList:{}", path, this.entry, visibleIntervalList);

    }

    public String getPath() {
        return path;
    }

    @Override
    public int read() throws IOException {
        byte[] b = new byte[1];
        int numberOfBytesRead = read(b, 0, 1);
        if (numberOfBytesRead < 0) {
            return -1;
        } else {
            return (b[0] & 0xFF);
        }
    }

    @Override
    public int read(final byte[] b, final int off, final int len) throws IOException {

        if (b == null) {
            throw new IllegalArgumentException("null byte array passed in to read() method");
        }
        if (off >= b.length) {
            throw new IllegalArgumentException("offset greater than length of array");
        }
        if (len < 0) {
            throw new IllegalArgumentException("requested read length is less than zero");
        }
        if (len > (b.length - off)) {
            throw new IllegalArgumentException(
                    "requested read length is more than will fit after requested offset in buffer");
        }

        ByteBuffer buf = ByteBuffer.wrap(b, off, len);
        return read(buf);

    }

    // implement ByteBufferReadable
    public synchronized int read(ByteBuffer buf) throws IOException {
        int bytesRead = read(position, buf, true);
        if (bytesRead > 0) {
            this.position += bytesRead;
        }
        return bytesRead;
    }

    /**
     * Reads from a position in the file, without using or moving that of the stream. Threads can do so at the same
     * time.
     *
     * @return the number of bytes read, or -1 at the end of the file
     */
    public int read(long position, ByteBuffer buf) throws IOException {
        if (closed) {
            throw EXCEPTION_STREAM_IS_CLOSED;
        }
        boolean inOrder = readEnds.remove(position) != null;
        readEnds.put(position + buf.remaining(), true);
        return read(position, buf, inOrder);
    }

    private int read(long position, ByteBuffer buf, boolean inOrder) throws IOException {

        if (position < 0) {
            throw new IllegalArgumentException("attempting to read from negative offset");
        }
        if (position >= contentLength) {
            return -1; // Hadoop prefers -1 to EOFException
        }

        long bytesRead = 0;
        long inlineEnd = Math.min(entry.getContent().size(), contentLength);
        if (position < inlineEnd) {
            int len = (int) Math.min(buf.remaining(), inlineEnd - position);
            entry.getContent().substring((int) position, (int) position + len).copyTo(buf);
            bytesRead = len;
        } else {
            // Use the known contentLength instead of recomputing from the entry to avoid
            // races
            bytesRead = SeaweedRead.read(this.filerClient, this.visibleIntervalList, position, buf,
                    this.contentLength, inOrder);
        }

        if (bytesRead > Integer.MAX_VALUE) {
            throw new IOException("Unexpected Content-Length");
        }

        // Clamp premature EOFs: do not return -1 unless position >= contentLength
        if (bytesRead < 0 && position < contentLength) {
            bytesRead = 0;
        }

        return (int) bytesRead;
    }

    public synchronized void seek(long n) throws IOException {
        if (closed) {
            throw EXCEPTION_STREAM_IS_CLOSED;
        }
        if (n < 0) {
            throw new EOFException("Cannot seek to a negative offset");
        }
        if (n > contentLength) {
            throw new EOFException("Attempted to seek or read past the end of the file");
        }
        this.position = n;
    }

    @Override
    public synchronized long skip(long n) throws IOException {
        if (closed) {
            throw EXCEPTION_STREAM_IS_CLOSED;
        }
        if (this.position == contentLength) {
            if (n > 0) {
                throw new EOFException("Attempted to seek or read past the end of the file");
            }
        }
        long newPos = this.position + n;
        if (newPos < 0) {
            newPos = 0;
            n = newPos - this.position;
        }
        if (newPos > contentLength) {
            newPos = contentLength;
            n = newPos - this.position;
        }
        seek(newPos);
        return n;
    }

    /**
     * Return the size of the remaining available bytes
     * if the size is less than or equal to {@link Integer#MAX_VALUE},
     * otherwise, return {@link Integer#MAX_VALUE}.
     * <p>
     * This is to match the behavior of DFSInputStream.available(),
     * which some clients may rely on (HBase write-ahead log reading in
     * particular).
     */
    @Override
    public synchronized int available() throws IOException {
        if (closed) {
            throw EXCEPTION_STREAM_IS_CLOSED;
        }
        final long remaining = this.contentLength - this.position;
        return remaining <= Integer.MAX_VALUE
                ? (int) remaining
                : Integer.MAX_VALUE;
    }

    /**
     * Returns the length of the file that this stream refers to. Note that the
     * length returned is the length
     * as of the time the Stream was opened. Specifically, if there have been
     * subsequent appends to the file,
     * they won't be reflected in the returned length.
     *
     * @return length of the file.
     * @throws IOException if the stream is closed
     */
    public long length() throws IOException {
        if (closed) {
            throw EXCEPTION_STREAM_IS_CLOSED;
        }
        return contentLength;
    }

    public synchronized long getPos() throws IOException {
        if (closed) {
            throw EXCEPTION_STREAM_IS_CLOSED;
        }
        return position;
    }

    @Override
    public synchronized void close() throws IOException {
        closed = true;
    }

}
