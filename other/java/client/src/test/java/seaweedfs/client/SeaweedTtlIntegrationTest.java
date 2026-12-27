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

public class SeaweedTtlIntegrationTest {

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
