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
    sc.parallelize(Seq((-1L, 10), (0L, 20), (1L, 30), (9L, 90),
      (Long.MinValue, 5), (Long.MaxValue, 99)), 2),
    sc.parallelize(Seq(
      Edge(-1L, -1L, "negative-self"), Edge(0L, 1L, "forward"),
      Edge(1L, 0L, "reverse"), Edge(1L, 1L, "self"),
      Edge(0L, 1L, "parallel"), Edge(Long.MinValue, Long.MinValue, "extreme-self"),
      Edge(Long.MinValue, Long.MaxValue, "extreme-link")), 2), -999)
  val filtered = graph.ops.removeSelfEdges()
  val empty = Graph(
    sc.parallelize(Seq.empty[(VertexId, Int)], 1),
    sc.parallelize(Seq.empty[Edge[String]], 1), -999)
    .ops.removeSelfEdges()
  val rows = Seq(graphJson("remove_self_edges", filtered), graphJson("empty", empty))
  val out = new PrintWriter("/evidence/remove-self-edges-results.json")
  out.print(rows.mkString("[", ",", "]"))
  out.close()
}
System.exit(0)
