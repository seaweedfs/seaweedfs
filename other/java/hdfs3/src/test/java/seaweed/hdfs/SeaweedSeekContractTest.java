package seaweed.hdfs;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.fs.contract.AbstractContractSeekTest;
import org.apache.hadoop.fs.contract.AbstractFSContract;
import org.apache.hadoop.fs.contract.ContractTestUtils;
import org.junit.Test;

import static org.junit.Assert.assertEquals;

public class SeaweedSeekContractTest extends AbstractContractSeekTest {

    @Override
    protected AbstractFSContract createContract(Configuration conf) {
        return new SeaweedContract(conf);
    }

    @Test
    public void testBytesReadAreCounted() throws Throwable {
        FileSystem fs = getFileSystem();
        Path file = path("testBytesReadAreCounted");
        ContractTestUtils.createFile(fs, file, true, new byte[12345]);

        FileSystem.Statistics statistics = FileSystem.getStatistics(fs.getScheme(), fs.getClass());
        long before = statistics.getBytesRead();
        assertEquals(12345, ContractTestUtils.readDataset(fs, file, 12345).length);
        assertEquals(12345, statistics.getBytesRead() - before);
    }
}
