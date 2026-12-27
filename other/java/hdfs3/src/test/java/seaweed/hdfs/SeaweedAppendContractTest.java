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
        FileSystem fs = getFileSystem();
        Path file = path("testAppendKeepsContentStoredInTheEntry");
        FilerClient filerClient = new FilerClient("localhost", 18888);
        try {
            assertTrue(filerClient.createEntry(file.getParent().toUri().getPath(),
                    filerClient.newFileEntry(file.getName(), 1, 0644, 0, 0, "", new String[0])
                            .setContent(ByteString.copyFromUtf8("first ")).build()));
        } finally {
            filerClient.shutdown();
        }

        try (FSDataOutputStream out = fs.append(file)) {
            out.write("second".getBytes());
        }

        assertEquals("first second", ContractTestUtils.readUTF8(fs, file, 12));
    }
}
