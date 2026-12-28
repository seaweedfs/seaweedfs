package seaweed.hdfs;

import com.google.protobuf.ByteString;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FSDataOutputStream;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.fs.contract.AbstractContractAppendTest;
import org.apache.hadoop.fs.contract.AbstractFSContract;
import org.apache.hadoop.fs.contract.ContractTestUtils;
import org.junit.Test;
import seaweedfs.client.FilerClient;
import seaweedfs.client.FilerProto;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

public class SeaweedAppendContractTest extends AbstractContractAppendTest {

    @Override
    protected AbstractFSContract createContract(Configuration conf) {
        return new SeaweedContract(conf);
    }

    @Override
    public void testRenameFileBeingAppended() {
        ContractTestUtils.skip("a stream writes to the path it was opened with");
    }

    @Test
    public void testAppendKeepsContentStoredInTheEntry() throws Throwable {
        assertEquals("first second", appendToContentInTheEntry("content", 6));
        // extended by another client: the size goes past the content
        assertEquals("first \0\0\0\0second", appendToContentInTheEntry("extended", 10));
        // and cut by one: it ends within the content
        assertEquals("fisecond", appendToContentInTheEntry("cut", 2));
    }

    private String appendToContentInTheEntry(String name, int size) throws Exception {
        FileSystem fs = getFileSystem();
        Path file = path(name);
        FilerClient filerClient = new FilerClient("localhost", 18888);
        try {
            FilerProto.Entry.Builder entry = filerClient.newFileEntry(name, 1, 0644, 0, 0, "", new String[0])
                    .setContent(ByteString.copyFromUtf8("first "));
            entry.getAttributesBuilder().setFileSize(size);
            assertTrue(filerClient.createEntry(file.getParent().toUri().getPath(), entry.build()));
        } finally {
            filerClient.shutdown();
        }

        try (FSDataOutputStream out = fs.append(file)) {
            out.write("second".getBytes());
        }
        return ContractTestUtils.readUTF8(fs, file, (int) fs.getFileStatus(file).getLen());
    }
}
