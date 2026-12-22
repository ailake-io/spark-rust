import java.io.PrintWriter
import org.apache.spark.graphx.VertexRDD

def pairRows(values: Seq[(Long, Int)]): String =
  values.sortBy(_._1).map { case (id, value) => s"[$id,$value]" }.mkString("[", ",", "]")

def probe(label: String, input: Seq[(Long, Int)], partitions: Int,
    keep: (Long, Int) => Boolean): String = {
  val source = VertexRDD(sc.parallelize(input, partitions))
  val filtered = source.filter { case (id, value) => keep(id, value) }
  s"{\"case\":\"$label\",\"input\":${pairRows(input)},\"vertices\":${pairRows(filtered.collect().toSeq)},\"partitions\":${filtered.partitions.length}}"
}

val extremes = Seq(
  (Long.MinValue, 20), (-3L, 3), (-2L, 2), (-1L, 1), (0L, 10),
  (1L, 11), (2L, 12), (3L, 13), (Long.MaxValue, 21))
val ordinary = Seq((1L, 10), (2L, 20), (3L, 30))
val rows = Seq(
  probe("even_ids_and_long_extremes", extremes, 3, (id, _) => id % 2L == 0L),
  probe("keep_all", ordinary, 2, (_, _) => true),
  probe("keep_none", ordinary, 3, (_, _) => false),
  probe("empty_four_partitions", Seq.empty, 4, (_, _) => true))

val writer = new PrintWriter("/evidence/vertex-rdd-filter-results.json")
writer.println(rows.mkString("[", ",\n", "]"))
writer.close()
System.exit(0)
