package seaweed.hdfs;

import io.grpc.Server;
import io.grpc.ServerBuilder;
import io.grpc.Status;
import io.grpc.stub.StreamObserver;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.fs.permission.FsPermission;
import org.apache.hadoop.test.LambdaTestUtils;
import org.junit.Test;
import seaweedfs.client.FilerProto;
import seaweedfs.client.SeaweedFilerGrpc;

import java.io.FileNotFoundException;
import java.io.IOException;
import java.net.URI;
import java.util.concurrent.Callable;

import static org.junit.Assert.assertFalse;

/** A filer that cannot answer: no call may take that for a missing file. */
public class SeaweedFilerErrorTest {

    @Test
    public void aFailedLookupIsNotAMissingFile() throws Exception {
        Server filer = ServerBuilder.forPort(0).addService(new SeaweedFilerGrpc.SeaweedFilerImplBase() {
            @Override
            public void getFilerConfiguration(FilerProto.GetFilerConfigurationRequest request,
                    StreamObserver<FilerProto.GetFilerConfigurationResponse> observer) {
                observer.onNext(FilerProto.GetFilerConfigurationResponse.getDefaultInstance());
                observer.onCompleted();
            }

            @Override
            public void lookupDirectoryEntry(FilerProto.LookupDirectoryEntryRequest request,
                    StreamObserver<FilerProto.LookupDirectoryEntryResponse> observer) {
                if (request.getName().equals("dir")) {
                    observer.onNext(FilerProto.LookupDirectoryEntryResponse.newBuilder()
                            .setEntry(FilerProto.Entry.newBuilder().setName("dir").setIsDirectory(true)).build());
                    observer.onCompleted();
                } else if (request.getName().equals("absent")) {
                    observer.onError(Status.NOT_FOUND.asRuntimeException());
                } else {
                    observer.onError(Status.UNAVAILABLE.withDescription("the store is down").asRuntimeException());
                }
            }
        }).build().start();
        Configuration conf = new Configuration();
        conf.setInt(SeaweedFileSystem.FS_SEAWEED_FILER_PORT_GRPC, filer.getPort());
        try (SeaweedFileSystem fs = new SeaweedFileSystem()) {
            fs.initialize(URI.create("seaweedfs://localhost:8888"), conf);
            Path p = new Path("/dir/file");
            fails("exists", () -> fs.exists(p));
            fails("getFileStatus", () -> fs.getFileStatus(p));
            fails("listStatus", () -> fs.listStatus(p));
            fails("open", () -> fs.open(p));
            fails("delete", () -> fs.delete(p, true));
            fails("rename", () -> fs.rename(p, new Path("/dir/other")));
            fails("rename to a missing path", () -> fs.rename(p, new Path("/dir/absent")));
            fails("mkdirs", () -> fs.mkdirs(p));
            fails("setPermission", () -> {
                fs.setPermission(p, FsPermission.getFileDefault());
                return null;
            });
            fails("setOwner", () -> {
                fs.setOwner(p, "u", "g");
                return null;
            });
        } finally {
            filer.shutdownNow().awaitTermination();
        }
    }

    private static void fails(String call, Callable<Object> eval) throws Exception {
        IOException e = LambdaTestUtils.intercept(IOException.class, "the store is down", call, eval);
        assertFalse(call + " threw " + e, e instanceof FileNotFoundException);
    }
}
