package seaweedfs.client;

import com.sun.net.httpserver.HttpServer;
import io.grpc.Server;
import io.grpc.ServerBuilder;
import io.grpc.Status;
import io.grpc.stub.StreamObserver;
import org.junit.After;
import org.junit.Test;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.Assert.assertEquals;

public class VolumeLocationTest {

    private interface Stop {
        void stop() throws Exception;
    }

    private final List<Stop> stops = new ArrayList<>();
    private final AtomicBoolean failNext = new AtomicBoolean();

    @After
    public void stopAll() throws Exception {
        for (Stop s : stops) {
            s.stop();
        }
    }

    @Test
    public void aMovedVolumeIsLookedUpAgain() throws Exception {
        HttpServer before = volumeServer("before");
        AtomicReference<HttpServer> location = new AtomicReference<>(before);
        FilerClient client = clusterWithVolume7At(location);
        assertEquals("before", read(client, "7,0100000001", 6));

        location.set(volumeServer("after"));
        before.stop(0);
        assertEquals("after", read(client, "7,0200000001", 5));
    }

    @Test
    public void aKnownLocationIsTriedAgainWithoutTheFiler() throws Exception {
        AtomicReference<HttpServer> location = new AtomicReference<>(volumeServer("data"));
        FilerClient client = clusterWithVolume7At(location);
        assertEquals("data", read(client, "7,0500000001", 4));

        failNext.set(true);
        location.set(null);
        assertEquals("data", read(client, "7,0600000001", 4));
    }

    @Test
    public void clustersDoNotShareLocations() throws Exception {
        FilerClient one = clusterWithVolume7At(new AtomicReference<>(volumeServer("one")));
        FilerClient two = clusterWithVolume7At(new AtomicReference<>(volumeServer("two")));
        assertEquals("one", read(one, "7,0300000001", 3));
        assertEquals("two", read(two, "7,0400000001", 3));
    }

    private static String read(FilerClient client, String fileId, int size) throws IOException {
        ByteBuffer buf = ByteBuffer.allocate(size);
        SeaweedRead.read(client, Collections.singletonList(
                new SeaweedRead.VisibleInterval(0, size, fileId, 1L, 0, true, null, false)), 0, buf, size);
        return new String(buf.array(), StandardCharsets.UTF_8);
    }

    private HttpServer volumeServer(String content) throws IOException {
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/", exchange -> {
            if (failNext.getAndSet(false)) {
                exchange.sendResponseHeaders(500, -1);
            } else {
                exchange.sendResponseHeaders(200, content.length());
                exchange.getResponseBody().write(content.getBytes(StandardCharsets.UTF_8));
            }
            exchange.close();
        });
        server.start();
        stops.add(() -> server.stop(0));
        return server;
    }

    private FilerClient clusterWithVolume7At(AtomicReference<HttpServer> location) throws IOException {
        Server filer = ServerBuilder.forPort(0).addService(new SeaweedFilerGrpc.SeaweedFilerImplBase() {
            @Override
            public void getFilerConfiguration(FilerProto.GetFilerConfigurationRequest request,
                    StreamObserver<FilerProto.GetFilerConfigurationResponse> observer) {
                observer.onNext(FilerProto.GetFilerConfigurationResponse.getDefaultInstance());
                observer.onCompleted();
            }

            @Override
            public void lookupVolume(FilerProto.LookupVolumeRequest request,
                    StreamObserver<FilerProto.LookupVolumeResponse> observer) {
                if (location.get() == null) {
                    observer.onError(Status.UNAVAILABLE.asRuntimeException());
                    return;
                }
                String url = "127.0.0.1:" + location.get().getAddress().getPort();
                observer.onNext(FilerProto.LookupVolumeResponse.newBuilder()
                        .putLocationsMap("7", FilerProto.Locations.newBuilder()
                                .addLocations(FilerProto.Location.newBuilder().setUrl(url)).build())
                        .build());
                observer.onCompleted();
            }
        }).build().start();
        FilerClient client = new FilerClient("localhost", filer.getPort());
        stops.add(client::shutdown);
        stops.add(() -> filer.shutdownNow().awaitTermination());
        return client;
    }
}
