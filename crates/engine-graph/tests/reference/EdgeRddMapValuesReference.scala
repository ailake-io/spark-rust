import java.io.PrintWriter
import org.apache.spark.graphx.{Edge, EdgeRDD}

def edgeRows(values: Seq[Edge[String]]): String =
  values.map(e => (e.srcId, e.dstId, e.attr)).sortBy(e => (e._1, e._2, e._3))
    .map { case (src, dst, attr) => s"[$src,$dst,\"$attr\"]" }.mkString("[", ",", "]")

def partitionGroups(values: Seq[Seq[Edge[String]]]): String =
  values.map(edges => edgeRows(edges)).mkString("[", ",", "]")

def probe(label: String, input: Seq[Edge[String]], partitions: Int): String = {
  val source = EdgeRDD.fromEdges[String, Int](sc.parallelize(input, partitions))
  val mapped = source.mapValues(edge => edge.attr.toUpperCase)
  val groupedPartitions = mapped.mapPartitionsWithIndex { (partitionId, edges) =>
    Iterator((partitionId, edges.toSeq))
  }.collect().sortBy(_._1).map(_._2)
  s"{\"case\":\"$label\",\"input\":${edgeRows(input)},\"edges\":${edgeRows(groupedPartitions.toSeq.flatten)},\"partitions\":${mapped.partitions.length},\"partitionEdges\":${partitionGroups(groupedPartitions.toSeq)}}"
}

val rows = Seq(
  probe("parallel_direction_self_and_extremes", Seq(
    Edge(1L, 2L, "a"), Edge(1L, 2L, "parallel"), Edge(2L, 1L, "back"),
    Edge(3L, 3L, "self"), Edge(Long.MinValue, Long.MaxValue, "extreme")), 3),
  probe("empty_four_partitions", Seq.empty, 4),
  probe("single_edge_one_partition", Seq(Edge(8L, 9L, "only")), 1),
  probe("empty_two_partitions", Seq.empty, 2))

val writer = new PrintWriter("/evidence/edge-rdd-map-values-results.json")
writer.println(rows.mkString("[", ",\n", "]"))
writer.close()
System.exit(0)
