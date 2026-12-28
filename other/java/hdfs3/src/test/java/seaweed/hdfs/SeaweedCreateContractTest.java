package seaweed.hdfs;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileAlreadyExistsException;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.fs.contract.AbstractContractCreateTest;
import org.apache.hadoop.fs.contract.AbstractFSContract;
import org.junit.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;

import static org.junit.Assert.assertEquals;

public class SeaweedCreateContractTest extends AbstractContractCreateTest {

    @Override
    protected AbstractFSContract createContract(Configuration conf) {
        return new SeaweedContract(conf);
    }

    @Test
    public void testOneOfSeveralClientsCreatesAFile() throws Throwable {
        FileSystem fs = getFileSystem();
        Path file = path("testOneOfSeveralClientsCreatesAFile");
        ExecutorService clients = Executors.newFixedThreadPool(8);
        try {
            CountDownLatch start = new CountDownLatch(1);
            List<Future<Integer>> results = new ArrayList<>();
            for (int i = 0; i < 8; i++) {
                results.add(clients.submit(() -> {
                    start.await();
                    try {
                        fs.create(file, false).close();
                        return 1;
                    } catch (FileAlreadyExistsException e) {
                        return 0;
                    }
                }));
            }
            start.countDown();
            int created = 0;
            for (Future<Integer> result : results) {
                created += result.get();
            }
            assertEquals("clients that created the file", 1, created);
        } finally {
            clients.shutdownNow();
        }
    }
}
