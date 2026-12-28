package seaweedfs.client;

import com.sun.net.httpserver.HttpServer;
import io.grpc.Server;
import io.grpc.ServerBuilder;
import io.grpc.stub.StreamObserver;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;

public class PositionedReadTest {

    private final Map<String, byte[]> chunks = new ConcurrentHashMap<>();
    private final List<String> requests = new CopyOnWriteArrayList<>();
    private volatile boolean ranges = true;
    private HttpServer volumeServer;
    private Server filer;
    private FilerClient client;

    @Before
    public void start() throws IOException {
        SeaweedRead.chunkCache = new ChunkCache(4);
        System.setProperty("sun.net.httpserver.nodelay", "true");
        volumeServer = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        volumeServer.setExecutor(Executors.newCachedThreadPool());
        volumeServer.createContext("/", exchange -> {
            byte[] body = chunks.get(exchange.getRequestURI().getPath().substring(1));
            String range = exchange.getRequestHeaders().getFirst("Range");
            requests.add(String.valueOf(range));
            if (range != null && ranges) {
                String[] ends = range.substring("bytes=".length()).split("-");
                body = Arrays.copyOfRange(body, Integer.parseInt(ends[0]), Integer.parseInt(ends[1]) + 1);
            }
            exchange.sendResponseHeaders(range != null && ranges ? 206 : 200, body.length);
            exchange.getResponseBody().write(body);
            exchange.close();
        });
        volumeServer.start();
        String url = "127.0.0.1:" + volumeServer.getAddress().getPort();
        filer = ServerBuilder.forPort(0).addService(new SeaweedFilerGrpc.SeaweedFilerImplBase() {
            @Override
            public void getFilerConfiguration(FilerProto.GetFilerConfigurationRequest request,
                    StreamObserver<FilerProto.GetFilerConfigurationResponse> observer) {
                observer.onNext(FilerProto.GetFilerConfigurationResponse.getDefaultInstance());
                observer.onCompleted();
            }

            @Override
            public void lookupVolume(FilerProto.LookupVolumeRequest request,
                    StreamObserver<FilerProto.LookupVolumeResponse> observer) {
                observer.onNext(FilerProto.LookupVolumeResponse.newBuilder()
                        .putLocationsMap("7", FilerProto.Locations.newBuilder()
                                .addLocations(FilerProto.Location.newBuilder().setUrl(url)).build())
                        .build());
                observer.onCompleted();
            }
        }).build().start();
        client = new FilerClient("localhost", filer.getPort());
    }

    @After
    public void stop() throws Exception {
        client.shutdown();
        filer.shutdownNow().awaitTermination();
        volumeServer.stop(0);
        ((ExecutorService) volumeServer.getExecutor()).shutdown();
        SeaweedRead.chunkCache = new ChunkCache(4);
    }

    @Test
    public void onlyTheRequestedPartIsFetched() throws Exception {
        for (boolean supported : new boolean[]{true, false}) {
            ranges = supported;
            requests.clear();
            byte[] content = new byte[100000];
            new Random(1).nextBytes(content);
            try (SeaweedInputStream in = open(content, content.length)) {
                in.seek(10);
                assertArrayEquals(Arrays.copyOfRange(content, 50000, 50100), read(in, 50000, 100));
                assertArrayEquals(Arrays.copyOfRange(content, 200, 300), read(in, 200, 100));
                assertEquals("the position of the stream", 10, in.getPos());
            }
            // a server that ignores the range sends the whole chunk, which is kept
            assertEquals(supported ? Arrays.asList("bytes=50000-50099", "bytes=200-299") : Arrays.asList("bytes=50000-50099"), requests);
        }
    }

    @Test
    public void readsInOrderFetchWholeChunks() throws Exception {
        byte[] content = new byte[100000];
        new Random(2).nextBytes(content);
        try (SeaweedInputStream in = open(content, 40000)) {
            for (int position = 0; position < content.length; position += 1000) {
                assertArrayEquals(Arrays.copyOfRange(content, position, position + 1000), read(in, position, 1000));
            }
            assertEquals("at the end of the file", -1, in.read(content.length, ByteBuffer.allocate(1)));
        }
        assertEquals(Arrays.asList("bytes=0-999", "null", "null", "null"), requests);
    }

    @Test
    public void threadsReadAnywhereAtTheSameTime() throws Exception {
        byte[] content = new byte[100000];
        new Random(3).nextBytes(content);
        ExecutorService executor = Executors.newFixedThreadPool(8);
        try (SeaweedInputStream in = open(content, 7000)) {
            List<Future<Void>> reads = new ArrayList<>();
            for (int thread = 0; thread < 8; thread++) {
                Random random = new Random(thread);
                reads.add(executor.submit(() -> {
                    for (int i = 0; i < 25; i++) {
                        int position = random.nextInt(content.length);
                        int size = Math.min(1 + random.nextInt(20000), content.length - position);
                        assertArrayEquals(Arrays.copyOfRange(content, position, position + size), read(in, position, size));
                    }
                    return null;
                }));
            }
            for (Future<Void> read : reads) {
                read.get();
            }
        } finally {
            executor.shutdown();
        }
    }

    private static byte[] read(SeaweedInputStream in, long position, int size) throws IOException {
        byte[] bytes = new byte[size];
        assertEquals(size, in.read(position, ByteBuffer.wrap(bytes)));
        return bytes;
    }

    private SeaweedInputStream open(byte[] content, int chunkSize) throws IOException {
        FilerProto.Entry.Builder entry = FilerProto.Entry.newBuilder();
        for (int offset = 0; offset < content.length; offset += chunkSize) {
            byte[] chunk = Arrays.copyOfRange(content, offset, Math.min(offset + chunkSize, content.length));
            String fileId = "7," + chunks.size() + "00000001";
            chunks.put(fileId, chunk);
            entry.addChunks(FilerProto.FileChunk.newBuilder().setFileId(fileId).setOffset(offset).setSize(chunk.length));
        }
        return new SeaweedInputStream(client, "/dir/file", entry.build());
    }
}
