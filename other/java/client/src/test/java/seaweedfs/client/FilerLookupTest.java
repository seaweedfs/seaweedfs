package seaweedfs.client;

import io.grpc.Server;
import io.grpc.ServerBuilder;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.stub.StreamObserver;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import java.io.FileNotFoundException;
import java.io.IOException;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotEquals;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

public class FilerLookupTest {

    private static final String NO_ENTRY = "filer: no entry is found in filer store";

    private final List<String> created = new CopyOnWriteArrayList<>();
    private volatile Status lookupStatus;
    private volatile boolean failOnlyFirst;
    private Server filer;
    private FilerClient client;

    @Before
    public void startFiler() throws Exception {
        filer = ServerBuilder.forPort(0).addService(new SeaweedFilerGrpc.SeaweedFilerImplBase() {
            @Override
            public void getFilerConfiguration(FilerProto.GetFilerConfigurationRequest request,
                    StreamObserver<FilerProto.GetFilerConfigurationResponse> observer) {
                observer.onNext(FilerProto.GetFilerConfigurationResponse.getDefaultInstance());
                observer.onCompleted();
            }

            @Override
            public void lookupDirectoryEntry(FilerProto.LookupDirectoryEntryRequest request,
                    StreamObserver<FilerProto.LookupDirectoryEntryResponse> observer) {
                // the next lookup can come in as soon as this one is answered
                Status status = lookupStatus;
                if (failOnlyFirst) {
                    lookupStatus = Status.NOT_FOUND;
                }
                observer.onError(status.asRuntimeException());
            }

            @Override
            public void createEntry(FilerProto.CreateEntryRequest request,
                    StreamObserver<FilerProto.CreateEntryResponse> observer) {
                created.add(request.getEntry().getName());
                observer.onNext(FilerProto.CreateEntryResponse.getDefaultInstance());
                observer.onCompleted();
            }
        }).build().start();
        client = new FilerClient("localhost", filer.getPort());
    }

    @After
    public void stopFiler() throws Exception {
        client.shutdown();
        filer.shutdownNow().awaitTermination();
    }

    @Test
    public void aMissingEntryIsNull() {
        for (Status missing : new Status[]{Status.UNKNOWN.withDescription(NO_ENTRY), Status.NOT_FOUND}) {
            lookupStatus = missing;
            assertNull(client.lookupEntry("/d", "f"));
            assertFalse(client.exists("/d/f"));
            assertThrows(FileNotFoundException.class, () -> new SeaweedInputStream(client, "/d/f"));
        }
        assertTrue(client.touch("/f", 0644));
        assertTrue(client.mkdirs("/d", 0755));
        assertEquals(Arrays.asList("f", "d"), created);
    }

    @Test
    public void aFailedLookupIsNotAMissingEntry() {
        for (Status failure : new Status[]{Status.UNAVAILABLE, Status.UNKNOWN, Status.INTERNAL.withDescription(NO_ENTRY)}) {
            lookupStatus = failure;
            assertThrows(StatusRuntimeException.class, () -> client.lookupEntry("/d", "f"));
            assertThrows(StatusRuntimeException.class, () -> client.exists("/d/f"));
            IOException e = assertThrows(IOException.class, () -> new SeaweedInputStream(client, "/d/f"));
            assertNotEquals(FileNotFoundException.class, e.getClass());
            assertFalse(client.touch("/f", 0644));
            assertFalse(client.mkdirs("/d", 0755));
        }
        // a parent that could not be checked is not left to the filer, which would not know the mode
        failOnlyFirst = true;
        lookupStatus = Status.UNAVAILABLE;
        assertFalse(client.mkdirs("/parent/child", 0755));
        assertTrue("created " + created, created.isEmpty());
    }
}
