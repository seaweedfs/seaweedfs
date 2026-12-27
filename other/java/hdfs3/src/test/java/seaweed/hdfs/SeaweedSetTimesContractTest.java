package seaweed.hdfs;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileStatus;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.fs.contract.AbstractContractSetTimesTest;
import org.apache.hadoop.fs.contract.AbstractFSContract;
import org.apache.hadoop.fs.contract.ContractTestUtils;
import org.apache.hadoop.fs.permission.FsPermission;
import org.apache.hadoop.test.LambdaTestUtils;
import org.junit.Test;

import java.io.FileNotFoundException;

import static org.junit.Assert.assertEquals;

public class SeaweedSetTimesContractTest extends AbstractContractSetTimesTest {

    @Override
    protected AbstractFSContract createContract(Configuration conf) {
        return new SeaweedContract(conf);
    }

    @Test
    public void testSetTimes() throws Throwable {
        FileSystem fs = getFileSystem();
        Path file = path("testSetTimes");
        ContractTestUtils.touch(fs, file);

        fs.setTimes(file, 1700000000123L, 1600000000456L);
        assertTimes(1700000000123L, 1600000000456L, fs.getFileStatus(file));
        fs.setTimes(file, -1, 1650000000000L);
        assertTimes(1700000000123L, 1650000000000L, fs.getFileStatus(file));
        fs.setTimes(file, 1500000000000L, -1);
        assertTimes(1500000000000L, 1650000000000L, fs.getFileStatus(file));
    }

    private static void assertTimes(long mtime, long atime, FileStatus status) {
        assertEquals("modification time", mtime, status.getModificationTime());
        assertEquals("access time", atime, status.getAccessTime());
    }

    @Test
    public void testAttributesOfAMissingFile() throws Throwable {
        FileSystem fs = getFileSystem();
        Path missing = path("missing");
        LambdaTestUtils.intercept(FileNotFoundException.class,
                () -> fs.setPermission(missing, FsPermission.getFileDefault()));
        LambdaTestUtils.intercept(FileNotFoundException.class, () -> fs.setOwner(missing, "user", "group"));
    }
}
