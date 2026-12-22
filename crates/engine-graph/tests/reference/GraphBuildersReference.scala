import org.apache.spark.graphx._
import java.io.PrintWriter

{
  def q(s: String): String = "\"" + s.replace("\\", "\\\\").replace("\"", "\\\"") + "\""
  def vertexRows(graph: Graph[String, String]): String =
    graph.vertices.collect().sortBy(_._1)
      .map { case (id, attr) => s"[$id,${q(attr)}]" }.mkString("[", ",", "]")
  def edgeRows(graph: Graph[String, String]): String =
    graph.edges.collect().sortBy(edge => (edge.srcId, edge.dstId, edge.attr))
      .map(edge => s"[${edge.srcId},${edge.dstId},${q(edge.attr)}]")
      .mkString("[", ",", "]")
  def graphRows(graph: Graph[String, String]): String =
    s"{\"vertices\":${vertexRows(graph)},\"edges\":${edgeRows(graph)}}"

  val vertices = Seq((1L, "one"), (3L, "three"), (9L, "isolated"))
  val edges = Seq(
    Edge(1L, 2L, "a"), Edge(2L, 1L, "back"), Edge(1L, 2L, "parallel"),
    Edge(4L, 4L, "self"), Edge(Long.MinValue, 2L, "extreme"))
  val graphWithExplicitVertices = Graph[String, String](
    sc.parallelize(vertices, 2), sc.parallelize(edges, 3), "default")
  val graphFromEdges = Graph.fromEdges(sc.parallelize(edges, 3), "default")
  val emptyApply = Graph[String, String](
    sc.parallelize(Seq.empty[(VertexId, String)], 1),
    sc.parallelize(Seq.empty[Edge[String]], 1),
    "default")
  val emptyFromEdges = Graph.fromEdges(sc.parallelize(Seq.empty[Edge[String]], 1), "default")

  val result = s"{\"graph_apply\":${graphRows(graphWithExplicitVertices)}," +
    s"\"from_edges\":${graphRows(graphFromEdges)}," +
    s"\"empty_apply\":${graphRows(emptyApply)}," +
    s"\"empty_from_edges\":${graphRows(emptyFromEdges)}}"
  val out = new PrintWriter("/evidence/graph-builders.json")
  out.print(result)
  out.close()
}
System.exit(0)
