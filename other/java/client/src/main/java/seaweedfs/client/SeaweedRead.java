package seaweedfs.client;

import io.grpc.StatusRuntimeException;
import org.apache.http.Header;
import org.apache.http.HeaderElement;
import org.apache.http.HttpEntity;
import org.apache.http.HttpHeaders;
import org.apache.http.HttpStatus;
import org.apache.http.client.entity.GzipDecompressingEntity;
import org.apache.http.client.methods.CloseableHttpResponse;
import org.apache.http.client.methods.HttpGet;
import org.apache.http.util.EntityUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.DataInputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.*;
import java.util.concurrent.TimeUnit;

public class SeaweedRead {

    private static final Logger LOG = LoggerFactory.getLogger(SeaweedRead.class);

    static ChunkCache chunkCache = new ChunkCache(4);

    // returns bytesRead
    public static long read(FilerClient filerClient, List<VisibleInterval> visibleIntervals,
            final long position, final ByteBuffer buf, final long fileSize) throws IOException {
        return read(filerClient, visibleIntervals, position, buf, fileSize, true);
    }

    static long read(FilerClient filerClient, List<VisibleInterval> visibleIntervals,
            final long position, final ByteBuffer buf, final long fileSize, final boolean inOrder) throws IOException {

        int originalRemaining = buf.remaining();
        List<ChunkView> chunkViews = viewFromVisibles(visibleIntervals, position, originalRemaining);

        // TODO parallel this
        long readCount = 0;
        long startOffset = position;
        for (ChunkView chunkView : chunkViews) {

            if (startOffset < chunkView.logicOffset) {
                long gap = chunkView.logicOffset - startOffset;
                LOG.debug("zero [{},{})", startOffset, startOffset + gap);
                putZeros(buf, gap);
                readCount += gap;
                startOffset += gap;
            }

            int len = readChunkView(filerClient, startOffset, buf, chunkView, inOrder);

            LOG.debug("read [{},{}) {} size {}", startOffset, startOffset + len, chunkView.fileId, chunkView.size);

            readCount += len;
            startOffset += len;

        }

        // Fix: Calculate the correct limit based on the read position and requested
        // size,
        // not the buffer's absolute limit. This fixes the 78-byte EOF error when
        // seeking
        // near the end of the file.
        long limit = Math.min(position + originalRemaining, fileSize);

        if (startOffset < limit) {
            long gap = limit - startOffset;
            LOG.debug("zero2 [{},{})", startOffset, startOffset + gap);
            putZeros(buf, gap);
            readCount += gap;
            startOffset += gap;
        }

        return readCount;
    }

    // locate returns where the volume of fileId is, as the client remembers it or, with refresh, as the filer has it now.
    static FilerProto.Locations locate(FilerClient filerClient, String fileId, boolean refresh) throws IOException {
        String volumeId = parseVolumeId(fileId);
        FilerProto.Locations locations = refresh ? null : filerClient.volumeIdCache.getLocations(volumeId);
        if (locations == null) {
            SeaweedFilerGrpc.SeaweedFilerBlockingStub filer = filerClient.getBlockingStub();
            if (refresh) {
                filer = filer.withDeadlineAfter(10, TimeUnit.SECONDS); // the known locations are still worth a retry
            }
            try {
                locations = filer.lookupVolume(
                        FilerProto.LookupVolumeRequest.newBuilder().addVolumeIds(volumeId).build())
                        .getLocationsMapMap().get(volumeId);
            } catch (StatusRuntimeException e) {
                throw new IOException("failed to locate fileId " + fileId, e);
            }
            if (locations == null || locations.getLocationsCount() == 0) {
                throw new IOException("failed to locate fileId " + fileId);
            }
            filerClient.volumeIdCache.setLocations(volumeId, locations);
        }
        return locations;
    }

    // For a read in order the whole chunk is fetched, and the cache has it for the reads that follow. For any other
    // only the part that is asked for.
    private static int readChunkView(FilerClient filerClient, long startOffset, ByteBuffer buf, ChunkView chunkView,
            boolean inOrder) throws IOException {

        int len = (int) chunkView.size - (int) (startOffset - chunkView.logicOffset);
        int srcOffset = (int) (startOffset - chunkView.logicOffset + chunkView.offset);
        byte[] chunkData = chunkCache.getChunk(chunkView.fileId);

        if (chunkData == null && !inOrder && !chunkView.isCompressed
                && (chunkView.cipherKey == null || chunkView.cipherKey.length == 0)) {
            buf.put(fetchChunkData(filerClient, chunkView, locate(filerClient, chunkView.fileId, false), srcOffset, len));
            return len;
        }

        if (chunkData == null) {
            chunkData = doFetchFullChunkData(filerClient, chunkView, locate(filerClient, chunkView.fileId, false));
            chunkCache.setChunk(chunkView.fileId, chunkData);
        }

        LOG.debug("readChunkView fid:{} chunkData.length:{} chunkView.offset:{} chunkView[{};{}) startOffset:{}",
                chunkView.fileId, chunkData.length, chunkView.offset, chunkView.logicOffset,
                chunkView.logicOffset + chunkView.size, startOffset);
        // The fetched chunk can be shorter than the view claims when a read briefly
        // returns an empty body (seen right after an append). Fail clearly instead of
        // letting ByteBuffer.put throw an opaque IndexOutOfBoundsException.
        if (srcOffset < 0 || len < 0 || srcOffset > chunkData.length - len) {
            throw new IOException("chunk " + chunkView.fileId + " returned " + chunkData.length
                    + " bytes, need [" + srcOffset + "," + ((long) srcOffset + len) + ")");
        }
        buf.put(chunkData, srcOffset, len);

        return len;
    }

    // EntityUtils.toByteArray copies a body twice, in pieces of 4 KB. One of a known length is read into its array.
    private static byte[] toByteArray(HttpEntity entity) throws IOException {
        long length = entity.getContentLength();
        if (length < 0 || length > Integer.MAX_VALUE) {
            return EntityUtils.toByteArray(entity);
        }
        byte[] data = new byte[(int) length];
        try (DataInputStream content = new DataInputStream(entity.getContent())) {
            content.readFully(data);
        }
        return data;
    }

    public static byte[] doFetchFullChunkData(FilerClient filerClient, ChunkView chunkView,
            FilerProto.Locations locations) throws IOException {
        return fetchChunkData(filerClient, chunkView, locations, 0, -1);
    }

    // fetches length bytes of the chunk from offset on, or all of it with a length of -1
    private static byte[] fetchChunkData(FilerClient filerClient, ChunkView chunkView,
            FilerProto.Locations locations, int offset, int length) throws IOException {

        byte[] data = null;
        IOException lastException = null;
        Set<FilerProto.Location> tried = new HashSet<>();
        for (long waitTime = 1000L; waitTime < 10 * 1000; ) {
            for (FilerProto.Location location : locations.getLocationsList()) {
                String url = filerClient.getChunkUrl(chunkView.fileId, location.getUrl(), location.getPublicUrl());
                try {
                    byte[] fetched = doFetchOneChunkData(filerClient, chunkView, url, offset, length);
                    // An empty (or null) body for a chunk we are reading from is never
                    // valid; treat it as a transient failure so the retry loop tries
                    // another location and backs off, rather than caching an empty chunk.
                    if (fetched == null || fetched.length == 0) {
                        lastException = new IOException("empty or null response for chunk " + chunkView.fileId + " from " + url);
                        continue;
                    }
                    data = fetched;
                    lastException = null;
                    break;
                } catch (IOException ioe) {
                    LOG.debug("doFetchFullChunkData {} :{}", url, ioe);
                    lastException = ioe;
                }
            }
            if (data != null) {
                break;
            }
            // the volume may have moved: another location is tried at once
            tried.addAll(locations.getLocationsList());
            try {
                locations = locate(filerClient, chunkView.fileId, true);
            } catch (IOException ioe) {
                LOG.debug("doFetchFullChunkData {}", chunkView.fileId, ioe);
            }
            if (!tried.containsAll(locations.getLocationsList())) {
                continue;
            }
            try {
                Thread.sleep(waitTime);
            } catch (InterruptedException e) {
            }
            waitTime += waitTime / 2;
        }

        if (lastException != null) {
            throw lastException;
        }

        LOG.debug("doFetchFullChunkData fid:{} chunkData.length:{}", chunkView.fileId, data.length);

        return data;

    }

    private static byte[] doFetchOneChunkData(FilerClient filerClient, ChunkView chunkView, String url,
            int offset, int length) throws IOException {

        HttpGet request = new HttpGet(url);

        if (length < 0) {
            request.setHeader(HttpHeaders.ACCEPT_ENCODING, "gzip");
        } else {
            request.setHeader(HttpHeaders.ACCEPT_ENCODING, "identity");
            request.setHeader(HttpHeaders.RANGE, "bytes=" + offset + "-" + (offset + length - 1));
        }

        String authHeader = FilerSecurityContext.getBasicAuthHeaderValue();
        if (filerClient.isProxyChunkUrl(url)) {
            authHeader = filerClient.getFilerCredentials().getAuthorizationHeaderValue(false);
            request.setConfig(SeaweedUtil.PROXY_CHUNK_REQUEST_CONFIG);
        }
        if (authHeader != null) {
            request.setHeader(HttpHeaders.AUTHORIZATION, authHeader);
        }

        byte[] data = null;

        CloseableHttpResponse response = SeaweedUtil.getClosableHttpClient().execute(request);

        try {
            int status = response.getStatusLine().getStatusCode();
            if (status / 100 != 2) {
                throw new IOException("fetch " + url + ": " + response.getStatusLine());
            }

            HttpEntity entity = response.getEntity();

            Header contentEncodingHeader = entity.getContentEncoding();

            if (contentEncodingHeader != null) {
                HeaderElement[] encodings = contentEncodingHeader.getElements();
                for (int i = 0; i < encodings.length; i++) {
                    if (encodings[i].getName().equalsIgnoreCase("gzip")) {
                        entity = new GzipDecompressingEntity(entity);
                        break;
                    }
                }
            }

            data = toByteArray(entity);
            if (length >= 0) {
                int from = status == HttpStatus.SC_PARTIAL_CONTENT ? 0 : offset;
                if (data.length < from + length) {
                    throw new IOException("chunk " + chunkView.fileId + " returned " + data.length + " bytes, need ["
                            + from + "," + (from + length) + ")");
                }
                if (status != HttpStatus.SC_PARTIAL_CONTENT) {
                    // the whole chunk, from a server that ignores ranges
                    chunkCache.setChunk(chunkView.fileId, data);
                }
                data = Arrays.copyOfRange(data, from, from + length);
            }

            EntityUtils.consume(entity);

        } finally {
            response.close();
            request.releaseConnection();
        }

        if (chunkView.cipherKey != null && chunkView.cipherKey.length != 0) {
            try {
                data = SeaweedCipher.decrypt(data, chunkView.cipherKey);
            } catch (Exception e) {
                throw new IOException("fail to decrypt", e);
            }
        }

        if (chunkView.isCompressed) {
            data = Gzip.decompress(data);
        }

        LOG.debug("doFetchOneFullChunkData url:{} chunkData.length:{}", url, data.length);

        return data;

    }

    private static final byte[] ZEROS = new byte[64 * 1024];

    // the buffer may hold what an earlier read left in it
    private static void putZeros(ByteBuffer buf, long count) {
        for (; count > 0; count -= ZEROS.length) {
            buf.put(ZEROS, 0, (int) Math.min(count, ZEROS.length));
        }
    }

    protected static List<ChunkView> viewFromVisibles(List<VisibleInterval> visibleIntervals, long offset, long size) {
        List<ChunkView> views = new ArrayList<>();

        long stop = offset + size;
        for (VisibleInterval chunk : visibleIntervals) {
            long chunkStart = Math.max(offset, chunk.start);
            long chunkStop = Math.min(stop, chunk.stop);
            if (chunkStart < chunkStop) {
                boolean isFullChunk = chunk.isFullChunk && chunk.start == offset && chunk.stop <= stop;
                views.add(new ChunkView(
                        chunk.fileId,
                        chunkStart - chunk.start + chunk.chunkOffset,
                        chunkStop - chunkStart,
                        chunkStart,
                        isFullChunk,
                        chunk.cipherKey,
                        chunk.isCompressed));
            }
        }
        return views;
    }

    public static List<VisibleInterval> nonOverlappingVisibleIntervals(
            final FilerClient filerClient, List<FilerProto.FileChunk> chunkList) throws IOException {

        chunkList = FileChunkManifest.resolveChunkManifest(filerClient, chunkList);

        return ReadChunks.readResolvedChunks(chunkList);

    }

    public static String parseVolumeId(String fileId) {
        int commaIndex = fileId.lastIndexOf(',');
        if (commaIndex > 0) {
            return fileId.substring(0, commaIndex);
        }
        return fileId;
    }

    public static long fileSize(FilerProto.Entry entry) {
        long chunksSize = totalSize(entry.getChunksList());
        long attrSize = entry.getAttributes().getFileSize();
        long finalSize = Math.max(chunksSize, attrSize);
        return finalSize;
    }

    public static long totalSize(List<FilerProto.FileChunk> chunksList) {
        long size = 0;
        for (FilerProto.FileChunk chunk : chunksList) {
            long t = chunk.getOffset() + chunk.getSize();
            if (size < t) {
                size = t;
            }
        }
        return size;
    }

    public static class VisibleInterval {
        public final long start;
        public final long stop;
        public final long modifiedTime;
        public final String fileId;
        public final long chunkOffset;
        public final boolean isFullChunk;
        public final byte[] cipherKey;
        public final boolean isCompressed;

        public VisibleInterval(long start, long stop, String fileId, long modifiedTime, long chunkOffset,
                boolean isFullChunk, byte[] cipherKey, boolean isCompressed) {
            this.start = start;
            this.stop = stop;
            this.modifiedTime = modifiedTime;
            this.fileId = fileId;
            this.chunkOffset = chunkOffset;
            this.isFullChunk = isFullChunk;
            this.cipherKey = cipherKey;
            this.isCompressed = isCompressed;
        }

        @Override
        public String toString() {
            return "VisibleInterval{" +
                    "start=" + start +
                    ", stop=" + stop +
                    ", modifiedTime=" + modifiedTime +
                    ", fileId='" + fileId + '\'' +
                    ", isFullChunk=" + isFullChunk +
                    ", cipherKey=" + Arrays.toString(cipherKey) +
                    ", isCompressed=" + isCompressed +
                    '}';
        }
    }

    public static class ChunkView {
        public final String fileId;
        public final long offset;
        public final long size;
        public final long logicOffset;
        public final boolean isFullChunk;
        public final byte[] cipherKey;
        public final boolean isCompressed;

        public ChunkView(String fileId, long offset, long size, long logicOffset, boolean isFullChunk, byte[] cipherKey,
                boolean isCompressed) {
            this.fileId = fileId;
            this.offset = offset;
            this.size = size;
            this.logicOffset = logicOffset;
            this.isFullChunk = isFullChunk;
            this.cipherKey = cipherKey;
            this.isCompressed = isCompressed;
        }

        @Override
        public String toString() {
            return "ChunkView{" +
                    "fileId='" + fileId + '\'' +
                    ", offset=" + offset +
                    ", size=" + size +
                    ", logicOffset=" + logicOffset +
                    ", isFullChunk=" + isFullChunk +
                    ", cipherKey=" + Arrays.toString(cipherKey) +
                    ", isCompressed=" + isCompressed +
                    '}';
        }
    }

}
