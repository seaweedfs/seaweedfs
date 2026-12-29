package seaweedfs.client;

import com.sun.net.httpserver.HttpServer;
import io.grpc.Server;
import io.grpc.ServerBuilder;
import io.grpc.stub.StreamObserver;
import org.junit.Test;

import java.net.InetSocketAddress;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertThrows;

public class SeaweedTtlIntegrationTest {

    // Chunks written before keep their ttl, so the file would outlive them or leave them behind.
    @Test
    public void testTtlCannotChangeOnceDataIsWritten() throws Exception {
        Server filer = ServerBuilder.forPort(0).addService(new SeaweedFilerGrpc.SeaweedFilerImplBase() {
            @Override
            public void getFilerConfiguration(FilerProto.GetFilerConfigurationRequest request,
                    StreamObserver<FilerProto.GetFilerConfigurationResponse> observer) {
                observer.onNext(FilerProto.GetFilerConfigurationResponse.getDefaultInstance());
                observer.onCompleted();
            }
        }).build().start();
        FilerClient client = new FilerClient("localhost", filer.getPort());
        try {
            FilerProto.Entry.Builder existing = FilerProto.Entry.newBuilder().setName("appended")
                    .setAttributes(FilerProto.FuseAttributes.newBuilder().setTtlSec(7200).setFileSize(4))
                    .addChunks(FilerProto.FileChunk.newBuilder().setFileId("7,100000000").setSize(4));
            SeaweedOutputStream appending = new SeaweedOutputStream(client, "/dir/appended", existing, 4, 1024, "");
            appending.setTtlSec(7200);
            assertThrows(IllegalStateException.class, () -> appending.setTtlSec(0));
            assertEquals(7200, existing.getAttributes().getTtlSec());

            FilerProto.Entry.Builder positioned = FilerProto.Entry.newBuilder().setName("positioned")
                    .setAttributes(FilerProto.FuseAttributes.newBuilder());
            SeaweedOutputStream atOffset = new SeaweedOutputStream(client, "/dir/positioned", positioned, 4, 1024, "");
            assertThrows(IllegalStateException.class, () -> atOffset.setTtlSec(3600));

            FilerProto.Entry.Builder chunked = FilerProto.Entry.newBuilder().setName("chunked")
                    .setAttributes(FilerProto.FuseAttributes.newBuilder())
                    .addChunks(FilerProto.FileChunk.newBuilder().setFileId("7,100000000").setSize(4));
            SeaweedOutputStream withChunk = new SeaweedOutputStream(client, "/dir/chunked", chunked, 0, 1024, "");
            assertThrows(IllegalStateException.class, () -> withChunk.setTtlSec(3600));

            SeaweedOutputStream fresh = new SeaweedOutputStream(client, "/dir/fresh");
            assertThrows(IllegalArgumentException.class, () -> fresh.setTtlSec(-1));
            fresh.write("data".getBytes());
            assertThrows(IllegalStateException.class, () -> fresh.setTtlSec(3600));
        } finally {
            client.shutdown();
            filer.shutdownNow().awaitTermination();
        }
    }

    // The filer drops an expired entry without its chunks, which have to expire on their own.
    @Test
    public void testChunksGetTheTtlOfTheFile() throws Exception {
        List<Integer> requested = new CopyOnWriteArrayList<>();
        List<Integer> stored = new CopyOnWriteArrayList<>();
        HttpServer volumeServer = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        volumeServer.createContext("/", exchange -> {
            byte[] buffer = new byte[4096];
            while (exchange.getRequestBody().read(buffer) >= 0) {
                // the whole request is read before the answer
            }
            exchange.getResponseHeaders().add("ETag", "\"uploaded\"");
            exchange.sendResponseHeaders(201, -1);
            exchange.close();
        });
        volumeServer.start();
        Server filer = ServerBuilder.forPort(0).addService(new SeaweedFilerGrpc.SeaweedFilerImplBase() {
            @Override
            public void getFilerConfiguration(FilerProto.GetFilerConfigurationRequest request,
                    StreamObserver<FilerProto.GetFilerConfigurationResponse> observer) {
                observer.onNext(FilerProto.GetFilerConfigurationResponse.getDefaultInstance());
                observer.onCompleted();
            }

            @Override
            public void assignVolume(FilerProto.AssignVolumeRequest request,
                    StreamObserver<FilerProto.AssignVolumeResponse> observer) {
                requested.add(request.getTtlSec());
                observer.onNext(FilerProto.AssignVolumeResponse.newBuilder().setFileId("7,100000000")
                        .setLocation(FilerProto.Location.newBuilder()
                                .setUrl("127.0.0.1:" + volumeServer.getAddress().getPort()))
                        .build());
                observer.onCompleted();
            }

            @Override
            public void createEntry(FilerProto.CreateEntryRequest request,
                    StreamObserver<FilerProto.CreateEntryResponse> observer) {
                stored.add(request.getEntry().getAttributes().getTtlSec());
                observer.onNext(FilerProto.CreateEntryResponse.getDefaultInstance());
                observer.onCompleted();
            }
        }).build().start();
        FilerClient client = new FilerClient("localhost", filer.getPort());
        try {
            try (SeaweedOutputStream out = new SeaweedOutputStream(client, "/dir/expires")) {
                out.setTtlSec(3600);
                out.write("data".getBytes());
            }
            FilerProto.Entry.Builder entry = FilerProto.Entry.newBuilder().setName("expires")
                    .setAttributes(FilerProto.FuseAttributes.newBuilder().setTtlSec(7200));
            try (SeaweedOutputStream out = new SeaweedOutputStream(client, "/dir/expires", entry, 0, 1024, "")) {
                out.write("data".getBytes());
            }
            try (SeaweedOutputStream out = new SeaweedOutputStream(client, "/dir/stays")) {
                out.write("data".getBytes());
            }
            assertEquals("asked for the chunks", Arrays.asList(3600, 7200, 0), requested);
            assertEquals("stored with the entries", Arrays.asList(3600, 7200, 0), stored);
        } finally {
            client.shutdown();
            filer.shutdownNow().awaitTermination();
            volumeServer.stop(0);
        }
    }
}
