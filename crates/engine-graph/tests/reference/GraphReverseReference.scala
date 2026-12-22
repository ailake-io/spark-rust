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
      (-2L, "negative"), (0L, "zero"), (1L, "one"), (2L, "two"),
      (9L, "endpoint"), (777L, "isolated"),
      (Long.MinValue, "minimum"), (Long.MaxValue, "maximum")), 2),
    sc.parallelize(Seq(
      Edge(-2L, 0L, 1), Edge(0L, 1L, 2), Edge(0L, 1L, 3),
      Edge(1L, -2L, 4), Edge(1L, 1L, 5), Edge(2L, 9L, 6),
      Edge(Long.MinValue, Long.MaxValue, 7)), 2), "default")
  val empty = Graph(
    sc.parallelize(Seq.empty[(VertexId, String)], 1),
    sc.parallelize(Seq.empty[Edge[Int]], 1), "default")
  val rows = Seq(graphJson("reverse", graph.reverse), graphJson("empty", empty.reverse))
  val out = new PrintWriter("/evidence/graph-reverse-results.json")
  out.print(rows.mkString("[", ",", "]"))
  out.close()
}
System.exit(0)
