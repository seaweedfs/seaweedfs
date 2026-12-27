package seaweedfs.client;

import com.google.protobuf.ByteString;
import io.grpc.Server;
import io.grpc.ServerBuilder;
import io.grpc.stub.StreamObserver;
import org.junit.Assert;
import org.junit.Test;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Random;

public class SeaweedReadTest {

    // A chunk fetch that briefly returns an empty body (observed right after an
    // append) must not overrun the buffer with an opaque IndexOutOfBoundsException.
    @Test
    public void testReadChunkShorterThanViewFailsCleanly() throws IOException {
        String fileId = "7,readchunkshort01";
        SeaweedRead.volumeIdCache.setLocations("7",
                FilerProto.Locations.newBuilder()
                        .addLocations(FilerProto.Location.newBuilder().setUrl("localhost:0").build())
                        .build());
        // seed the chunk cache with an empty body so the fetch is skipped
        SeaweedRead.chunkCache.setChunk(fileId, new byte[0]);

        List<SeaweedRead.VisibleInterval> visibles = new ArrayList<>();
        visibles.add(new SeaweedRead.VisibleInterval(0, 175, fileId, 1L, 0, true, null, false));

        ByteBuffer buf = ByteBuffer.allocate(175);
        try {
            SeaweedRead.read(null, visibles, 0, buf, 175);
            Assert.fail("expected IOException for a chunk shorter than its view");
        } catch (IOException e) {
            Assert.assertTrue(e.getMessage(), e.getMessage().contains(fileId));
            Assert.assertTrue(e.getMessage(), e.getMessage().contains("[0,175)"));
        }
    }

    // The caller's buffer is larger than the content and holds other bytes.
    @Test
    public void testReadInlineContent() throws IOException {
        FilerProto.Entry entry = FilerProto.Entry.newBuilder()
                .setContent(ByteString.copyFromUtf8("content"))
                .setAttributes(FilerProto.FuseAttributes.newBuilder().setFileSize(7))
                .build();
        Assert.assertEquals("content", readAll(entry));

        // extended past its content
        entry = entry.toBuilder().setAttributes(FilerProto.FuseAttributes.newBuilder().setFileSize(10)).build();
        Assert.assertEquals("content\0\0\0", readAll(entry));
    }

    @Test
    public void testReadHolesAsZeros() throws IOException {
        SeaweedRead.volumeIdCache.setLocations("7", FilerProto.Locations.newBuilder()
                .addLocations(FilerProto.Location.newBuilder().setUrl("localhost:0")).build());
        SeaweedRead.chunkCache.setChunk("7,readholes01", "data".getBytes());

        Assert.assertEquals("\0\0data\0\0\0", readAll(FilerProto.Entry.newBuilder()
                .addChunks(FilerProto.FileChunk.newBuilder().setFileId("7,readholes01").setOffset(2).setSize(4))
                .setAttributes(FilerProto.FuseAttributes.newBuilder().setFileSize(9))
                .build()));
    }

    // The filer fetches a remote file and answers with its chunks, named by fid only.
    @Test
    public void testReadRemoteFile() throws Exception {
        SeaweedRead.volumeIdCache.setLocations("7", FilerProto.Locations.newBuilder()
                .addLocations(FilerProto.Location.newBuilder().setUrl("localhost:0")).build());
        SeaweedRead.chunkCache.setChunk("7,100000002", "remote data".getBytes());
        FilerProto.Entry remote = FilerProto.Entry.newBuilder()
                .setRemoteEntry(FilerProto.RemoteEntry.newBuilder().setRemoteSize(11))
                .setAttributes(FilerProto.FuseAttributes.newBuilder().setFileSize(11))
                .build();

        Server filer = ServerBuilder.forPort(0).addService(new SeaweedFilerGrpc.SeaweedFilerImplBase() {
            @Override
            public void getFilerConfiguration(FilerProto.GetFilerConfigurationRequest request,
                    StreamObserver<FilerProto.GetFilerConfigurationResponse> observer) {
                observer.onNext(FilerProto.GetFilerConfigurationResponse.getDefaultInstance());
                observer.onCompleted();
            }

            @Override
            public void cacheRemoteObjectToLocalCluster(FilerProto.CacheRemoteObjectToLocalClusterRequest request,
                    StreamObserver<FilerProto.CacheRemoteObjectToLocalClusterResponse> observer) {
                observer.onNext(FilerProto.CacheRemoteObjectToLocalClusterResponse.newBuilder()
                        .setEntry(remote.toBuilder().addChunks(FilerProto.FileChunk.newBuilder().setSize(11)
                                .setFid(FilerProto.FileId.newBuilder().setVolumeId(7).setFileKey(1).setCookie(2))))
                        .build());
                observer.onCompleted();
            }
        }).build().start();
        FilerClient filerClient = new FilerClient("localhost", filer.getPort());
        try {
            Assert.assertEquals("remote data", readAll(filerClient, remote));
        } finally {
            filerClient.shutdown();
            filer.shutdownNow().awaitTermination();
        }
    }

    private static String readAll(FilerProto.Entry entry) throws IOException {
        return readAll(null, entry);
    }

    private static String readAll(FilerClient filerClient, FilerProto.Entry entry) throws IOException {
        StringBuilder read = new StringBuilder();
        try (SeaweedInputStream in = new SeaweedInputStream(filerClient, "/dir/file", entry)) {
            byte[] buf = new byte[64];
            Arrays.fill(buf, (byte) 'x');
            for (int n; (n = in.read(buf)) >= 0; Arrays.fill(buf, (byte) 'x')) {
                read.append(new String(buf, 0, n));
            }
        }
        return read.toString();
    }

    @Test
    public void testNonOverlappingVisibleIntervals() throws IOException {
        List<FilerProto.FileChunk> chunks = new ArrayList<>();
        chunks.add(FilerProto.FileChunk.newBuilder()
                .setFileId("aaa")
                .setOffset(0)
                .setSize(100)
                .setModifiedTsNs(1000)
                .build());
        chunks.add(FilerProto.FileChunk.newBuilder()
                .setFileId("bbb")
                .setOffset(100)
                .setSize(133)
                .setModifiedTsNs(2000)
                .build());

        List<SeaweedRead.VisibleInterval> visibleIntervals = SeaweedRead.nonOverlappingVisibleIntervals(null, chunks);
        for (SeaweedRead.VisibleInterval visibleInterval : visibleIntervals) {
            System.out.println("visible:" + visibleInterval);
        }

        Assert.assertEquals(visibleIntervals.size(), 2);

        SeaweedRead.VisibleInterval visibleInterval = visibleIntervals.get(0);
        Assert.assertEquals(visibleInterval.start, 0);
        Assert.assertEquals(visibleInterval.stop, 100);
        Assert.assertEquals(visibleInterval.modifiedTime, 1000);
        Assert.assertEquals(visibleInterval.fileId, "aaa");

        visibleInterval = visibleIntervals.get(1);
        Assert.assertEquals(visibleInterval.start, 100);
        Assert.assertEquals(visibleInterval.stop, 233);
        Assert.assertEquals(visibleInterval.modifiedTime, 2000);
        Assert.assertEquals(visibleInterval.fileId, "bbb");

        List<SeaweedRead.ChunkView> chunkViews = SeaweedRead.viewFromVisibles(visibleIntervals, 0, 233);

        SeaweedRead.ChunkView chunkView = chunkViews.get(0);
        Assert.assertEquals(chunkView.offset, 0);
        Assert.assertEquals(chunkView.size, 100);
        Assert.assertEquals(chunkView.logicOffset, 0);
        Assert.assertEquals(chunkView.fileId, "aaa");

        chunkView = chunkViews.get(1);
        Assert.assertEquals(chunkView.offset, 0);
        Assert.assertEquals(chunkView.size, 133);
        Assert.assertEquals(chunkView.logicOffset, 100);
        Assert.assertEquals(chunkView.fileId, "bbb");


    }


    @Test
    public void testReadResolvedChunks() throws IOException {
        List<FilerProto.FileChunk> chunks = new ArrayList<>();
        chunks.add(FilerProto.FileChunk.newBuilder()
                .setFileId("a")
                .setOffset(0)
                .setSize(100)
                .setModifiedTsNs(1)
                .build());
        chunks.add(FilerProto.FileChunk.newBuilder()
                .setFileId("b")
                .setOffset(50)
                .setSize(100)
                .setModifiedTsNs(2)
                .build());
        chunks.add(FilerProto.FileChunk.newBuilder()
                .setFileId("c")
                .setOffset(200)
                .setSize(50)
                .setModifiedTsNs(3)
                .build());
        chunks.add(FilerProto.FileChunk.newBuilder()
                .setFileId("d")
                .setOffset(250)
                .setSize(50)
                .setModifiedTsNs(4)
                .build());
        chunks.add(FilerProto.FileChunk.newBuilder()
                .setFileId("e")
                .setOffset(175)
                .setSize(100)
                .setModifiedTsNs(5)
                .build());

        List<SeaweedRead.VisibleInterval> visibleIntervals = ReadChunks.readResolvedChunks(chunks);
        for (SeaweedRead.VisibleInterval visibleInterval : visibleIntervals) {
            System.out.println("visible:" + visibleInterval);
        }

        Assert.assertEquals(4, visibleIntervals.size());

        SeaweedRead.VisibleInterval visibleInterval = visibleIntervals.get(0);
        Assert.assertEquals(visibleInterval.start, 0);
        Assert.assertEquals(visibleInterval.stop, 50);
        Assert.assertEquals(visibleInterval.modifiedTime, 1);
        Assert.assertEquals(visibleInterval.fileId, "a");

        visibleInterval = visibleIntervals.get(1);
        Assert.assertEquals(visibleInterval.start, 50);
        Assert.assertEquals(visibleInterval.stop, 150);
        Assert.assertEquals(visibleInterval.modifiedTime, 2);
        Assert.assertEquals(visibleInterval.fileId, "b");

        visibleInterval = visibleIntervals.get(2);
        Assert.assertEquals(visibleInterval.start, 175);
        Assert.assertEquals(visibleInterval.stop, 275);
        Assert.assertEquals(visibleInterval.modifiedTime, 5);
        Assert.assertEquals(visibleInterval.fileId, "e");

        visibleInterval = visibleIntervals.get(3);
        Assert.assertEquals(visibleInterval.start, 275);
        Assert.assertEquals(visibleInterval.stop, 300);
        Assert.assertEquals(visibleInterval.modifiedTime, 4);
        Assert.assertEquals(visibleInterval.fileId, "d");

    }


    @Test
    public void testRandomizedReadResolvedChunks() throws IOException {
        Random random = new Random();
        int limit = 1024*1024;
        long[] array = new long[limit];
        List<FilerProto.FileChunk> chunks = new ArrayList<>();
        for (long ts=0;ts<1024;ts++){
            int x = random.nextInt(limit);
            int y = random.nextInt(limit);
            int size = Math.min(Math.abs(x-y), 1024);
            chunks.add(randomWrite(array, Math.min(x,y), size, ts));
        }

        List<SeaweedRead.VisibleInterval> visibleIntervals = ReadChunks.readResolvedChunks(chunks);
        for (SeaweedRead.VisibleInterval visibleInterval : visibleIntervals) {
            System.out.println("visible:" + visibleInterval);
            for (int i = (int) visibleInterval.start; i<visibleInterval.stop; i++) {
                Assert.assertEquals(array[i], visibleInterval.modifiedTime);
            }
        }

    }
    private FilerProto.FileChunk randomWrite(long[] array, int start, int size, long ts) {
        for (int i=start;i<start+size;i++) {
            array[i] = ts;
        }
        return FilerProto.FileChunk.newBuilder()
                .setFileId("")
                .setOffset(start)
                .setSize(size)
                .setModifiedTsNs(ts)
                .build();
    }
}
