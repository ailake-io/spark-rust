import org.apache.spark.graphx._
import java.io.PrintWriter

{
  def q(s: String): String = "\"" + s.replace("\\", "\\\\").replace("\"", "\\\"") + "\""
  def graphJson(name: String, graph: Graph[_, _]): String = {
    val vertices = graph.vertices.collect().sortBy(_._1)
      .map { case (id, attr) => s"[$id,${q(attr.toString)}]" }.mkString("[", ",", "]")
    val edges = graph.edges.collect().sortBy(e => (e.srcId, e.dstId, e.attr.toString))
      .map(e => s"[${e.srcId},${e.dstId},${q(e.attr.toString)}]").mkString("[", ",", "]")
    s"{\"name\":${q(name)},\"vertices\":$vertices,\"edges\":$edges}"
  }

  val graph = Graph(
    sc.parallelize(Seq(
      (-2L, 10), (0L, 20), (1L, 30), (2L, 40), (9L, 90),
      (777L, 777), (Long.MinValue, 5), (Long.MaxValue, 50)), 2),
    sc.parallelize(Seq(
      Edge(-2L, 0L, 1), Edge(0L, 1L, 2), Edge(1L, 0L, 3),
      Edge(1L, 1L, 4), Edge(0L, 1L, 5), Edge(2L, 9L, 6),
      Edge(Long.MinValue, Long.MaxValue, 7)), 2), -999)
  val sameType = graph.mapEdges[Int]((edge: Edge[Int]) => edge.attr + (edge.srcId % 13L).toInt - (edge.dstId % 7L).toInt)
  val changedType = graph.mapEdges[String]((edge: Edge[Int]) => s"${edge.srcId}->${edge.dstId}:${edge.attr * 3}")
  val emptyGraph: Graph[Int, Int] = Graph(
    sc.parallelize(Seq.empty[(VertexId, Int)], 1),
    sc.parallelize(Seq.empty[Edge[Int]], 1), 0)
  val empty = emptyGraph.mapEdges[String]((edge: Edge[Int]) => edge.attr.toString)
  val rows = Seq(
    graphJson("same_type", sameType),
    graphJson("changed_type", changedType),
    graphJson("empty", empty))
  val out = new PrintWriter("/evidence/map-edges-results.json")
  out.print(rows.mkString("[", ",", "]"))
  out.close()
}
System.exit(0)
