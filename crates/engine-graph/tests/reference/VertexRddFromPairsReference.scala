import java.io.PrintWriter

import org.apache.spark.graphx.{VertexRDD, VertexId}

def pairs(values: Seq[(VertexId, Int)]): String =
  values.sortBy(_._1).map { case (id, value) => s"[$id,$value]" }.mkString("[", ",", "]")

def probe(label: String, rows: Seq[(VertexId, Int)], partitions: Int): String = {
  try {
    val result = VertexRDD(sc.parallelize(rows, partitions))
    s"{\"case\":\"$label\",\"input\":${pairs(rows)},\"vertices\":${pairs(result.collect().toSeq)},\"partitions\":${result.partitions.length},\"hashPartitions\":${result.partitioner.map(_.numPartitions).getOrElse(-1)}}"
  } catch {
    case error: Throwable =>
      val message = Option(error.getMessage).getOrElse("").replace("\"", "\\\"")
      s"{\"case\":\"$label\",\"input\":${pairs(rows)},\"exceptionClass\":\"${error.getClass.getSimpleName}\",\"message\":\"$message\"}"
  }
}

val rows = Seq(
  probe("duplicates_and_long_extremes", Seq((1L, 10), (1L, 11), (2L, 20), (Long.MinValue, -1), (Long.MaxValue, 99)), 3),
  probe("empty_three_partitions", Seq.empty, 3),
  probe("empty_one_partition", Seq.empty, 1),
  probe("single_partition", Seq((8L, 80), (9L, 90)), 1),
  probe("duplicates_reversed", Seq((7L, 71), (7L, 72), (7L, 73)), 1),
  probe("zero_partitions", Seq((1L, 1)), 0))

val writer = new PrintWriter("/evidence/vertex-rdd-from-pairs-results.json")
writer.println(rows.mkString("[", ",\n", "]"))
writer.close()
System.exit(0)
