import java.io.PrintWriter

import org.apache.spark.graphx.{VertexRDD, VertexId}
import org.apache.spark.rdd.RDD

def pairs(values: Seq[(VertexId, Int)]): String =
  values.sortBy(_._1).map { case (id, value) => s"[$id,$value]" }.mkString("[", ",", "]")

def probe(
    label: String,
    baseRows: Seq[(VertexId, Int)],
    messages: Seq[(VertexId, Int)],
    basePartitions: Int = 3,
    messagePartitions: Int = 2): String = {
  try {
    val base = VertexRDD(sc.parallelize(baseRows, basePartitions))
    val messageRDD: RDD[(VertexId, Int)] = sc.parallelize(messages, messagePartitions)
    val result = base.aggregateUsingIndex(messageRDD, (left: Int, right: Int) => left + right)
    val output = pairs(result.collect().toSeq)
    val hashPartitions = result.partitioner.map(_.numPartitions).getOrElse(-1)
    s"{\"case\":\"$label\",\"base\":${pairs(baseRows)},\"messages\":${pairs(messages)},\"vertices\":$output,\"partitions\":${result.partitions.length},\"hashPartitions\":$hashPartitions}"
  } catch {
    case error: Throwable =>
      val message = Option(error.getMessage).getOrElse("").replace("\"", "\\\"")
      s"{\"case\":\"$label\",\"exceptionClass\":\"${error.getClass.getSimpleName}\",\"message\":\"$message\"}"
  }
}

val base = Seq((1L, 100), (2L, 200), (3L, 300), (Long.MinValue, 400), (Long.MaxValue, 500))
val rows = Seq(
  probe("duplicates_outside_and_long_extremes", base,
    Seq((2L, Int.MaxValue), (2L, 1), (2L, 5), (3L, -2), (99L, 7), (Long.MinValue, -10), (Long.MaxValue, 11))),
  probe("empty_messages", base, Seq.empty),
  probe("no_matching_vertex_ids", base, Seq((90L, 1), (91L, 2))),
  probe("empty_base", Seq.empty, Seq((1L, 10), (2L, 20))),
  probe("single_message", Seq((7L, 70), (8L, 80)), Seq((8L, 3), (100L, 9)), basePartitions = 1))

val writer = new PrintWriter("/evidence/vertex-rdd-aggregate-using-index-results.json")
writer.println(rows.mkString("[", ",\n", "]"))
writer.close()
System.exit(0)
