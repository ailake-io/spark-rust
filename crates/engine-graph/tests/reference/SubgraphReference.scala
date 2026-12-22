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
      (-1L, 20), (0L, 20), (1L, 30), (2L, 40), (99L, 99),
      (Long.MinValue, 10), (Long.MaxValue, 50), (100L, 1)), 2),
    sc.parallelize(Seq(
      Edge(-1L, 1L, 3), Edge(0L, 1L, 5), Edge(1L, 0L, 7), Edge(1L, 1L, 9),
      Edge(1L, 2L, 11), Edge(2L, 99L, 13), Edge(Long.MinValue, 1L, 15),
      Edge(99L, 1L, 17), Edge(2L, Long.MaxValue, 19), Edge(100L, 2L, 21),
      Edge(0L, 0L, 25), Edge(2L, 2L, 27)), 2), -999)
  val rows = Seq(
    graphJson("triplet_and_vertex_predicates", graph.subgraph(
      edge => edge.srcAttr < edge.dstAttr && edge.attr % 2 == 1,
      (id, attr) => id != 99L && attr < 90)),
    graphJson("vertex_only", graph.subgraph(
      (_: EdgeTriplet[Int, Int]) => true, (id, _) => id >= -1L && id <= 1L)),
    graphJson("empty", graph.subgraph(
      (_: EdgeTriplet[Int, Int]) => true, (_, _) => false)))
  val out = new PrintWriter("/evidence/subgraph-results.json")
  out.print(rows.mkString("[", ",", "]"))
  out.close()
}
System.exit(0)
