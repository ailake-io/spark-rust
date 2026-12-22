import java.io.PrintWriter

import org.apache.spark.graphx.{VertexRDD, VertexId}
import org.apache.spark.rdd.RDD

def pairs(values: Seq[(VertexId, Int)]): String =
  values.sortBy(_._1).map { case (id, value) => s"[$id,$value]" }.mkString("[", ",", "]")

def probe(
    label: String,
    baseRows: Seq[(VertexId, Int)],
    otherRows: Seq[(VertexId, Int)],
    otherIsVertexRDD: Boolean,
    basePartitions: Int = 3,
    otherPartitions: Int = 2): String = {
  try {
    val base = VertexRDD(sc.parallelize(baseRows, basePartitions))
    val otherRDD: RDD[(VertexId, Int)] = sc.parallelize(otherRows, otherPartitions)
    val result = if (otherIsVertexRDD) base.minus(VertexRDD(otherRDD)) else base.minus(otherRDD)
    val output = pairs(result.collect().toSeq)
    val hashPartitions = result.partitioner.map(_.numPartitions).getOrElse(-1)
    s"{\"case\":\"$label\",\"base\":${pairs(baseRows)},\"other\":${pairs(otherRows)},\"otherIsVertexRDD\":$otherIsVertexRDD,\"vertices\":$output,\"partitions\":${result.partitions.length},\"hashPartitions\":$hashPartitions}"
  } catch {
    case error: Throwable =>
      val message = Option(error.getMessage).getOrElse("")
      s"{\"case\":\"$label\",\"exceptionClass\":\"${error.getClass.getSimpleName}\",\"message\":\"${message.replace("\"", "\\\"")}\"}"
  }
}

val base = Seq((1L, 10), (2L, 20), (3L, 30), (Long.MinValue, 40), (Long.MaxValue, 50))
val rows = Seq(
  probe("plain_rdd_duplicates_extra_and_extremes", base,
    Seq((2L, 200), (3L, 300), (3L, 301), (99L, 990), (Long.MaxValue, 500)), false),
  probe("vertex_rdd_overlaps_and_extremes", base,
    Seq((1L, 100), (Long.MinValue, 400)), true, otherPartitions = 1),
  probe("plain_rdd_empty", base, Seq.empty, false),
  probe("vertex_rdd_empty", base, Seq.empty, true, otherPartitions = 3),
  probe("no_overlap", base, Seq((99L, 990), (100L, 1000)), true),
  probe("empty_base", Seq.empty, Seq((1L, 100)), false))

val writer = new PrintWriter("/evidence/vertex-rdd-minus-results.json")
writer.println(rows.mkString("[", ",\n", "]"))
writer.close()
System.exit(0)
