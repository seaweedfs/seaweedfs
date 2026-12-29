package seaweed.hdfs;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.contract.AbstractContractDeleteTest;
import org.apache.hadoop.fs.contract.AbstractFSContract;

public class SeaweedDeleteContractTest extends AbstractContractDeleteTest {

    @Override
    protected AbstractFSContract createContract(Configuration conf) {
        return new SeaweedContract(conf);
    }
}
