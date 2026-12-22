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
      (Long.MinValue, 5), (Long.MaxValue, 50), (100L, 1)), 2),
    sc.parallelize(Seq(
      Edge(-2L, 0L, 1), Edge(0L, 1L, 2), Edge(1L, 0L, 3), Edge(1L, 2L, 4),
      Edge(2L, 9L, 5), Edge(2L, 2L, 6), Edge(Long.MinValue, 1L, 7),
      Edge(2L, Long.MaxValue, 8), Edge(100L, 2L, 9)), 2), -999)

  val transformedFilter = graph.filter[String, String](
    g => g.mapVertices((_, attr) => (attr * 2).toString).mapEdges(e => (e.attr + 10).toString),
    epred = (edge: EdgeTriplet[String, String]) =>
      edge.srcAttr.toInt < edge.dstAttr.toInt && edge.attr.toInt >= 12,
    vpred = (id, attr) => id != 9L && attr.toInt >= 40)
  val emptyFilter = graph.filter[Int, Int](
    g => g,
    epred = (_: EdgeTriplet[Int, Int]) => true,
    vpred = (_, _) => false)
  val rows = Seq(
    graphJson("transformed_predicates_original_output", transformedFilter),
    graphJson("empty", emptyFilter))
  val out = new PrintWriter("/evidence/graph-filter-results.json")
  out.print(rows.mkString("[", ",", "]"))
  out.close()
}
System.exit(0)
