import java.io.PrintWriter

import org.apache.spark.graphx.{Edge, EdgeRDD, Graph, PartitionStrategy, VertexId}

def edgeRows(values: Seq[Edge[String]]): String =
  values.map(e => (e.srcId, e.dstId, e.attr)).sortBy(e => (e._1, e._2, e._3))
    .map { case (src, dst, attr) => s"[$src,$dst,\"$attr\"]" }.mkString("[", ",", "]")

def edgeRDD(values: Seq[Edge[String]], partitions: Int): EdgeRDD[String] =
  Graph.fromEdges[Int, String](sc.parallelize(values, 2), 0)
    .partitionBy(PartitionStrategy.EdgePartition1D, partitions).edges

def probe(
    label: String,
    left: Seq[Edge[String]],
    right: Seq[Edge[String]],
    leftPartitions: Int = 3,
    rightPartitions: Int = 3): String = {
  try {
    val leftRDD = edgeRDD(left, leftPartitions)
    val rightRDD = edgeRDD(right, rightPartitions)
    val result = leftRDD.innerJoin(rightRDD) { (src, dst, a, b) => s"$a|$b" }
    s"{\"case\":\"$label\",\"left\":${edgeRows(left)},\"right\":${edgeRows(right)},\"edges\":${edgeRows(result.collect().toSeq)},\"partitions\":${result.partitions.length}}"
  } catch {
    case error: Throwable =>
      val message = Option(error.getMessage).getOrElse("").replace("\"", "\\\"")
      s"{\"case\":\"$label\",\"left\":${edgeRows(left)},\"right\":${edgeRows(right)},\"exceptionClass\":\"${error.getClass.getSimpleName}\",\"message\":\"$message\"}"
  }
}

val rows = Seq(
  probe("parallel_duplicates", Seq(
    Edge(1L, 2L, "L1"), Edge(1L, 2L, "L2"), Edge(2L, 1L, "reverse"), Edge(3L, 3L, "self"), Edge(4L, 5L, "leftOnly")), Seq(
    Edge(1L, 2L, "R1"), Edge(1L, 2L, "R2"), Edge(1L, 2L, "R3"), Edge(2L, 1L, "back"), Edge(3L, 3L, "selfR"), Edge(8L, 9L, "rightOnly"))),
  probe("empty_right", Seq(Edge(1L, 2L, "a")), Seq.empty),
  probe("no_overlap", Seq(Edge(1L, 2L, "a")), Seq(Edge(2L, 1L, "b"))),
  probe("empty_left", Seq.empty, Seq(Edge(1L, 2L, "b"))),
  probe("long_extremes", Seq(Edge(Long.MinValue, Long.MaxValue, "extreme")), Seq(Edge(Long.MinValue, Long.MaxValue, "match"))),
  probe("partition_count_mismatch", Seq(Edge(1L, 2L, "a")), Seq(Edge(1L, 2L, "b")), 3, 2))

val writer = new PrintWriter("/evidence/edge-rdd-inner-join-results.json")
writer.println(rows.mkString("[", ",\n", "]"))
writer.close()
System.exit(0)
