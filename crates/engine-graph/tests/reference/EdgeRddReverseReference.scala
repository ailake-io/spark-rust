import java.io.PrintWriter

import org.apache.spark.graphx.{Edge, Graph, PartitionStrategy}

def edgeRows(values: Seq[Edge[String]]): String =
  values.map(e => (e.srcId, e.dstId, e.attr)).sortBy(e => (e._1, e._2, e._3))
    .map { case (src, dst, attr) => s"[$src,$dst,\"$attr\"]" }.mkString("[", ",", "]")

def probe(label: String, input: Seq[Edge[String]], partitions: Int = 3): String = {
  try {
    val graph = Graph.fromEdges[Int, String](sc.parallelize(input, 2), 0)
      .partitionBy(PartitionStrategy.EdgePartition1D, partitions)
    val result = graph.edges.reverse
    s"{\"case\":\"$label\",\"input\":${edgeRows(input)},\"edges\":${edgeRows(result.collect().toSeq)},\"partitions\":${result.partitions.length}}"
  } catch {
    case error: Throwable =>
      val message = Option(error.getMessage).getOrElse("").replace("\"", "\\\"")
      s"{\"case\":\"$label\",\"exceptionClass\":\"${error.getClass.getSimpleName}\",\"message\":\"$message\"}"
  }
}

val rows = Seq(
  probe("parallel_reverse_self_and_extremes", Seq(
    Edge(1L, 2L, "a"), Edge(1L, 2L, "parallel"), Edge(2L, 1L, "back"),
    Edge(3L, 3L, "self"), Edge(Long.MinValue, Long.MaxValue, "extreme"))),
  probe("empty_edges", Seq.empty),
  probe("single_edge_one_partition", Seq(Edge(8L, 9L, "only")), 1),
  probe("empty_edges_two_partitions", Seq.empty, 2))

val writer = new PrintWriter("/evidence/edge-rdd-reverse-results.json")
writer.println(rows.mkString("[", ",\n", "]"))
writer.close()
System.exit(0)
