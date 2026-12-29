package seaweed.hdfs;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.fs.contract.AbstractContractRenameTest;
import org.apache.hadoop.fs.contract.AbstractFSContract;
import org.apache.hadoop.fs.contract.ContractTestUtils;
import org.junit.Test;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

public class SeaweedRenameContractTest extends AbstractContractRenameTest {

    @Override
    protected AbstractFSContract createContract(Configuration conf) {
        return new SeaweedContract(conf);
    }

    @Test
    public void testRenameIntoAFolderThatHasTheName() throws Throwable {
        FileSystem fs = getFileSystem();
        Path source = path("testRenameIntoAFolderThatHasTheName/file");
        Path folder = path("testRenameIntoAFolderThatHasTheName/folder");
        ContractTestUtils.createFile(fs, source, true, "new".getBytes());
        ContractTestUtils.createFile(fs, new Path(folder, "file"), true, "old".getBytes());

        assertFalse("rename replaced a file", fs.rename(source, folder));

        assertIsFile(source);
        assertEquals("old", ContractTestUtils.readUTF8(fs, new Path(folder, "file"), 3));
    }

    @Test
    public void testRenameToTheSameName() throws Throwable {
        Path file = path("testRenameToTheSameName");
        assertFalse("rename of a missing file", getFileSystem().rename(file, file));

        ContractTestUtils.touch(getFileSystem(), file);
        assertTrue("rename of a file to its own name", getFileSystem().rename(file, file));
    }

    @Test
    public void testRenameAFolderIntoItself() throws Throwable {
        Path folder = path("testRenameAFolderIntoItself");
        mkdirs(folder);

        assertFalse("rename of a folder into itself", getFileSystem().rename(folder, new Path(folder, "inner")));

        assertIsDirectory(folder);
    }
}
