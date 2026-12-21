// Oracle: Spark 4.3.0 HashPartitioner applied to actual boxed Long vertex IDs.
import java.io.PrintWriter;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import org.apache.spark.HashPartitioner;

public class VertexPartitionReference {
    public static void main(String[] args) {
        long[] boundaries = {0,1,2,3,-1,-2,10,-10,100,-100,Integer.MIN_VALUE,Integer.MAX_VALUE,
            1L << 31,1L << 32,-(1L << 32),Long.MIN_VALUE,Long.MAX_VALUE};
        List<Long> ids = new ArrayList<>();
        for (long id : boundaries) ids.add(id);
        Random random = new Random(430072L);
        for (int i = 0; i < 128; i++) ids.add(random.nextLong());
        int[] partitions = {1,2,3,4,5,7,16,17,97,Integer.MAX_VALUE};
        PrintWriter out = new PrintWriter(System.out);
        out.println("vertex,partitions,expected");
        for (long id : ids) for (int n : partitions)
            out.printf("%d,%d,%d%n", id, n, new HashPartitioner(n).getPartition(Long.valueOf(id)));
        out.flush();
    }
}
