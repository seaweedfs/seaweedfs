package seaweed.hdfs;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.contract.AbstractBondedFSContract;

/**
 * Runs Hadoop's file system contract tests against the filer on localhost:8888.
 * They are skipped unless SEAWEEDFS_TEST_ENABLED=true is set in the environment.
 */
public class SeaweedContract extends AbstractBondedFSContract {

    public SeaweedContract(Configuration conf) {
        super(conf);
        addConfResource("contract/seaweedfs.xml");
        conf.setClass("fs.seaweedfs.impl", SeaweedFileSystem.class, FileSystem.class);
        if ("true".equalsIgnoreCase(System.getenv("SEAWEEDFS_TEST_ENABLED"))) {
            conf.set("fs.contract.test.fs.seaweedfs", "seaweedfs://localhost:8888/");
        }
    }

    @Override
    public String getScheme() {
        return "seaweedfs";
    }
}
