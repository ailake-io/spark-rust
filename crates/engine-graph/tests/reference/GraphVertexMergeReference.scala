import java.io.PrintWriter

import org.apache.spark.graphx.{Edge, EdgeRDD, VertexRDD, VertexId}

def vertexPairs(values: Seq[(VertexId, Int)]): String =
  values.sortBy(_._1).map { case (id, attr) => s"[$id,$attr]" }.mkString("[", ",", "]")

def edgePairs(values: Seq[Edge[String]]): String =
  values.map(e => (e.srcId, e.dstId, e.attr)).sortBy(e => (e._1, e._2, e._3))
    .map { case (src, dst, attr) => s"[$src,$dst,\"$attr\"]" }.mkString("[", ",", "]")

def probe(
    label: String,
    vertices: Seq[(VertexId, Int)],
    edges: Seq[Edge[String]],
    defaultValue: Int): String = {
  try {
    val edgeRDD = EdgeRDD.fromEdges[String, Int](sc.parallelize(edges, 2))
    val vertexRDD = VertexRDD(
      sc.parallelize(vertices, 3),
      edgeRDD,
      defaultValue,
      (left: Int, right: Int) => left + right)
    s"{\"case\":\"$label\",\"vertices\":${vertexPairs(vertexRDD.collect().toSeq)},\"edges\":${edgePairs(edgeRDD.collect().toSeq)}}"
  } catch {
    case error: Throwable =>
      val message = Option(error.getMessage).getOrElse("").replace("\"", "\\\"")
      s"{\"case\":\"$label\",\"exceptionClass\":\"${error.getClass.getSimpleName}\",\"message\":\"$message\"}"
  }
}

val edgeRows = Seq(
  Edge(1L, 2L, "a"),
  Edge(2L, 3L, "b"),
  Edge(3L, 3L, "self"),
  Edge(Long.MinValue, 1L, "extreme"),
  Edge(1L, 2L, "parallel"))
val rows = Seq(
  probe("duplicates_endpoints_and_extremes",
    Seq((1L, 10), (1L, 3), (2L, -5), (9L, 99)), edgeRows, 7),
  probe("empty_vertices_with_edges", Seq.empty, edgeRows, -4),
  probe("duplicates_without_edges", Seq((5L, 4), (5L, 6), (8L, -2)), Seq.empty, 100),
  probe("empty_graph", Seq.empty, Seq.empty, 11))

val writer = new PrintWriter("/evidence/graph-vertex-merge-results.json")
writer.println(rows.mkString("[", ",\n", "]"))
writer.close()
System.exit(0)
