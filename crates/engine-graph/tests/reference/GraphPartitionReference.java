// Generates the Rust conformance fixture using Spark 4.3.0's actual GraphX classes.
// java --class-path '/spark/jars/*' GraphPartitionReference.java > graphx_partitions.csv
import java.io.PrintWriter;
import java.lang.reflect.Method;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;

public class GraphPartitionReference {
    public static void main(String[] args) throws Exception {
        String[] strategies = {"EdgePartition1D", "EdgePartition2D", "RandomVertexCut", "CanonicalRandomVertexCut"};
        long[] ids = {0, 1, 2, 3, -1, -2, 10, -10, 100, -100,
            Integer.MIN_VALUE, Integer.MAX_VALUE, 1L << 32, -(1L << 32), Long.MIN_VALUE, Long.MAX_VALUE};
        int[] partitions = {1, 2, 3, 4, 5, 7, 9, 10, 16, 17, 97};
        List<long[]> edges = new ArrayList<>();
        for (long src : ids) for (long dst : ids) edges.add(new long[] {src, dst});
        Random random = new Random(430071L);
        for (int i = 0; i < 32; i++) edges.add(new long[] {random.nextLong(), random.nextLong()});
        PrintWriter out = new PrintWriter(System.out);
        out.println("strategy,src,dst,partitions,expected");
        for (String name : strategies) {
            Class<?> type = Class.forName("org.apache.spark.graphx.PartitionStrategy$" + name + "$");
            Object instance = type.getField("MODULE$").get(null);
            Method method = type.getMethod("getPartition", long.class, long.class, int.class);
            for (long[] edge : edges) for (int n : partitions) {
                int result = (Integer) method.invoke(instance, edge[0], edge[1], n);
                out.printf("%s,%d,%d,%d,%d%n", name, edge[0], edge[1], n, result);
            }
        }
        out.flush();
    }
}
