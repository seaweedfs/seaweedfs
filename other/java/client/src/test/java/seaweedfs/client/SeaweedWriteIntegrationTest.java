package seaweedfs.client;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import io.grpc.Server;
import io.grpc.ServerBuilder;
import io.grpc.stub.StreamObserver;
import org.junit.Test;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.Assert.*;

public class SeaweedWriteIntegrationTest {
    private static final byte[] BYTES = "prefix-upload\u0000payload-suffix".getBytes(StandardCharsets.UTF_8);
    private static final byte[] PAYLOAD = Arrays.copyOfRange(BYTES, 7, BYTES.length - 7);
    private static final String PROOF = "refused-before-append";

    @Test(timeout = 30000)
    public void testProvenRefusalReassignsOnce() throws Exception {
        for (boolean cipher : new boolean[]{false, true}) {
            try (UploadServer server = new UploadServer(cipher, 1, 409, PROOF, false)) {
                long before = System.currentTimeMillis();
                FilerProto.Entry.Builder entry = server.write();
                server.assertAttempts(2);
                assertEquals(1, entry.getChunksCount());
                FilerProto.FileChunk chunk = entry.getChunks(0);
                long written = TimeUnit.NANOSECONDS.toMillis(chunk.getModifiedTsNs());
                assertTrue("chunk time " + written, before <= written && written <= System.currentTimeMillis());
                assertEquals("7,200000000", chunk.getFileId());
                assertEquals(23, chunk.getOffset());
                assertEquals(PAYLOAD.length, chunk.getSize());
                assertEquals("uploaded", chunk.getETag());
                byte[] uploaded = server.payloads.get(1);
                if (cipher) {
                    uploaded = SeaweedCipher.decrypt(uploaded, chunk.getCipherKey().toByteArray());
                } else {
                    assertArrayEquals(PAYLOAD, server.payloads.get(0));
                }
                assertArrayEquals(PAYLOAD, uploaded);
            }
        }
    }

    @Test
    public void testLaterChunkHasALaterTime() {
        long last = 0;
        for (int i = 0; i < 100000; i++) {
            long time = SeaweedWrite.nextModifiedTsNs();
            assertTrue(time + " after " + last, time > last);
            last = time;
        }
    }

    @Test(timeout = 30000)
    public void testChunkOrdersAfterTheEntrysChunks() throws Exception {
        try (UploadServer server = new UploadServer(false, 0, 201, null, false)) {
            long ahead = SeaweedWrite.nextModifiedTsNs() + TimeUnit.HOURS.toNanos(1);
            FilerProto.Entry.Builder entry = FilerProto.Entry.newBuilder().addChunks(FilerProto.FileChunk.newBuilder()
                    .setFileId("3,100000000").setOffset(0).setSize(64).setModifiedTsNs(ahead));
            SeaweedWrite.writeData(entry, "", "", server.client, 23, BYTES, 7, PAYLOAD.length, "/upload");
            assertEquals(2, entry.getChunksCount());
            assertTrue(entry.getChunks(1).getModifiedTsNs() > ahead);
        }
    }

    @Test(timeout = 30000)
    public void testUnprovenConflictDoesNotRetry() throws Exception {
        for (String outcome : new String[]{null, "unknown", "REFUSED-BEFORE-APPEND"}) {
            try (UploadServer server = new UploadServer(false, 1, 409, outcome, false)) {
                server.assertWriteFails(1);
            }
        }
    }

    @Test(timeout = 30000)
    public void testRepeatedProvenRefusalDoesNotRetryAgain() throws Exception {
        try (UploadServer server = new UploadServer(false, 2, 409, PROOF, false)) {
            server.assertWriteFails(2);
        }
    }

    @Test(timeout = 30000)
    public void testTruncatedConflictRetainsRetryProof() throws Exception {
        try (UploadServer server = new UploadServer(false, 1, 409, null, true)) {
            assertNotNull(server.assertWriteFails(1).getCause());
        }
        try (UploadServer server = new UploadServer(false, 1, 409, PROOF, true)) {
            assertEquals(1, server.write().getChunksCount());
            server.assertAttempts(2);
        }
    }

    @Test(timeout = 30000)
    public void testOtherUploadErrorsKeepExistingRetry() throws Exception {
        try (UploadServer server = new UploadServer(false, 1, 500, PROOF, false)) {
            assertEquals(1, server.write().getChunksCount());
            server.assertAttempts(2);
        }
    }

    // The filer has rules for paths, so it gets the path and only what the caller asked for.
    @Test(timeout = 30000)
    public void testFilerChoosesPlacementByPath() throws Exception {
        try (UploadServer server = new UploadServer(false, 0, 0, null, false)) {
            try (SeaweedOutputStream out = new SeaweedOutputStream(server.client, "seaweedfs://localhost:8888/buckets/b/f")) {
                out.write(PAYLOAD);
            }
            server.assertAssigned(0, "/buckets/b/f", "");

            try (SeaweedOutputStream out = new SeaweedOutputStream(server.client, "/buckets/b/f", "010")) {
                out.write(PAYLOAD);
            }
            server.assertAssigned(1, "/buckets/b/f", "010");

            FilerProto.FileChunk chunk = FilerProto.FileChunk.newBuilder().setFileId("7,100000000").build();
            SeaweedWrite.writeMeta(server.client, "/buckets/b", FilerProto.Entry.newBuilder().setName("f")
                    .addAllChunks(Collections.nCopies(1001, chunk)));
            server.assertAssigned(2, "/buckets/b/f", "");
            SeaweedWrite.writeMeta("010", "", server.client, "/buckets/b", FilerProto.Entry.newBuilder().setName("f")
                    .addAllChunks(Collections.nCopies(1001, chunk)));
            server.assertAssigned(3, "/buckets/b/f", "010");
        }
    }

    // The ttl of a file is set when it is created; what is appended later expires with it, not by a newer rule.
    @Test(timeout = 30000)
    public void testAppendKeepsTheTtlOfTheFile() throws Exception {
        try (UploadServer server = new UploadServer(false, 0, 0, null, false)) {
            FilerProto.Entry.Builder entry = FilerProto.Entry.newBuilder().setName("f")
                    .setAttributes(FilerProto.FuseAttributes.newBuilder().setTtlSec(604800));
            try (SeaweedOutputStream out = new SeaweedOutputStream(server.client, "/dir/f", entry, 0, 1024, "")) {
                out.write(PAYLOAD);
            }
            assertEquals(604800, server.assigned.get(0).getTtlSec());

            FilerProto.FileChunk chunk = FilerProto.FileChunk.newBuilder().setFileId("7,100000000").build();
            SeaweedWrite.writeMeta(server.client, "/dir", entry.clearChunks().addAllChunks(Collections.nCopies(1001, chunk)));
            assertEquals(604800, server.assigned.get(1).getTtlSec());
            assertEquals(0, server.assigned.get(1).getReplication().length());
        }
    }

    private static final class UploadServer implements AutoCloseable {
        private final AtomicInteger assignments = new AtomicInteger();
        private final List<FilerProto.AssignVolumeRequest> assigned = Collections.synchronizedList(new ArrayList<>());
        private final AtomicInteger uploads = new AtomicInteger();
        private final List<byte[]> payloads = Collections.synchronizedList(new ArrayList<>());
        private final List<String> paths = Collections.synchronizedList(new ArrayList<>());
        private final List<String> auth = Collections.synchronizedList(new ArrayList<>());
        private final List<String> digests = Collections.synchronizedList(new ArrayList<>());
        private final HttpServer volume;
        private final Server filer;
        private final FilerClient client;

        private UploadServer(boolean cipher, int refusals, int status, String outcome, boolean truncated)
                throws IOException {
            volume = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
            volume.createContext("/", exchange -> upload(exchange, refusals, status, outcome, truncated));
            volume.start();
            filer = ServerBuilder.forPort(0).addService(new SeaweedFilerGrpc.SeaweedFilerImplBase() {
                @Override
                public void getFilerConfiguration(FilerProto.GetFilerConfigurationRequest request,
                        StreamObserver<FilerProto.GetFilerConfigurationResponse> observer) {
                    observer.onNext(FilerProto.GetFilerConfigurationResponse.newBuilder().setCipher(cipher)
                            .setCollection("default").setReplication("001").build());
                    observer.onCompleted();
                }

                @Override
                public void assignVolume(FilerProto.AssignVolumeRequest request,
                        StreamObserver<FilerProto.AssignVolumeResponse> observer) {
                    int attempt = assignments.incrementAndGet();
                    assigned.add(request);
                    observer.onNext(FilerProto.AssignVolumeResponse.newBuilder()
                            .setFileId("7," + attempt + "00000000")
                            .setAuth("token-" + attempt)
                            .setLocation(FilerProto.Location.newBuilder()
                                    .setUrl("127.0.0.1:" + volume.getAddress().getPort()))
                            .build());
                    observer.onCompleted();
                }

                @Override
                public void createEntry(FilerProto.CreateEntryRequest request,
                        StreamObserver<FilerProto.CreateEntryResponse> observer) {
                    observer.onNext(FilerProto.CreateEntryResponse.getDefaultInstance());
                    observer.onCompleted();
                }
            }).build().start();
            client = new FilerClient("127.0.0.1", filer.getPort());
        }

        private void assertAssigned(int index, String path, String replication) {
            FilerProto.AssignVolumeRequest request = assigned.get(index);
            assertEquals(path, request.getPath());
            assertEquals("", request.getCollection());
            assertEquals(replication, request.getReplication());
        }

        private void upload(HttpExchange exchange, int refusals, int status, String outcome, boolean truncated)
                throws IOException {
            try {
                ByteArrayOutputStream body = new ByteArrayOutputStream();
                byte[] buffer = new byte[1024];
                int count;
                while ((count = exchange.getRequestBody().read(buffer)) != -1) {
                    body.write(buffer, 0, count);
                }
                String multipart = new String(body.toByteArray(), StandardCharsets.ISO_8859_1);
                String boundary = exchange.getRequestHeaders().getFirst("Content-Type").split("boundary=")[1];
                boundary = boundary.replace("\"", "");
                int start = multipart.indexOf("\r\n\r\n") + 4;
                int end = multipart.lastIndexOf("\r\n--" + boundary);
                payloads.add(Arrays.copyOfRange(body.toByteArray(), start, end));
                paths.add(exchange.getRequestURI().getPath());
                auth.add(exchange.getRequestHeaders().getFirst("Authorization"));
                digests.add(exchange.getRequestHeaders().getFirst("Content-MD5"));
                int attempt = uploads.incrementAndGet();
                byte[] response = "{\"error\":\"read only; refused-before-append\"}"
                        .getBytes(StandardCharsets.UTF_8);
                if (attempt <= refusals) {
                    exchange.getResponseHeaders().add("Content-Type", "application/json");
                    if (outcome != null) {
                        exchange.getResponseHeaders().add("X-Seaweed-Write-Outcome", outcome);
                    }
                    exchange.sendResponseHeaders(status, response.length + (truncated ? 20 : 0));
                } else {
                    exchange.getResponseHeaders().add("ETag", "\"uploaded\"");
                    exchange.sendResponseHeaders(201, response.length);
                }
                exchange.getResponseBody().write(response);
            } finally {
                exchange.close();
            }
        }

        private FilerProto.Entry.Builder write() throws IOException {
            FilerProto.Entry.Builder entry = FilerProto.Entry.newBuilder();
            SeaweedWrite.writeData(entry, "", "", client, 23, BYTES, 7, PAYLOAD.length, "/upload");
            return entry;
        }

        private IOException assertWriteFails(int attempts) throws Exception {
            FilerProto.Entry.Builder entry = FilerProto.Entry.newBuilder();
            IOException error = null;
            try {
                SeaweedWrite.writeData(entry, "", "", client, 23, BYTES, 7, PAYLOAD.length, "/upload");
                fail("expected upload conflict");
            } catch (IOException expected) {
                assertNotNull(expected.getMessage());
                error = expected;
            }
            assertEquals(0, entry.getChunksCount());
            assertAttempts(attempts);
            return error;
        }

        private void assertAttempts(int attempts) throws Exception {
            assertEquals(attempts, assignments.get());
            assertEquals(attempts, uploads.get());
            for (int i = 0; i < attempts; i++) {
                assertEquals("/7," + (i + 1) + "00000000", paths.get(i));
                assertEquals("BEARER token-" + (i + 1), auth.get(i));
                assertEquals(Base64.getEncoder().encodeToString(MessageDigest.getInstance("MD5")
                        .digest(payloads.get(i))), digests.get(i));
            }
        }

        @Override
        public void close() throws InterruptedException {
            try {
                client.shutdown();
            } finally {
                filer.shutdownNow().awaitTermination(5, TimeUnit.SECONDS);
                volume.stop(0);
            }
        }
    }
}
