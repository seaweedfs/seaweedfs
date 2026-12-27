package seaweed.hdfs;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.fs.contract.AbstractContractMkdirTest;
import org.apache.hadoop.fs.contract.AbstractFSContract;
import org.apache.hadoop.fs.permission.FsPermission;
import org.junit.Test;

import static org.junit.Assert.assertEquals;

public class SeaweedMkdirContractTest extends AbstractContractMkdirTest {

    @Override
    protected AbstractFSContract createContract(Configuration conf) {
        return new SeaweedContract(conf);
    }

    @Test
    public void testMkdirsAppliesTheUmask() throws Throwable {
        FileSystem fs = getFileSystem();
        FsPermission.setUMask(fs.getConf(), new FsPermission("027"));

        Path parent = path("testMkdirsAppliesTheUmask");
        Path child = new Path(parent, "child");
        fs.mkdirs(child);
        assertEquals(new FsPermission("750"), fs.getFileStatus(parent).getPermission());
        assertEquals(new FsPermission("750"), fs.getFileStatus(child).getPermission());
    }
}
