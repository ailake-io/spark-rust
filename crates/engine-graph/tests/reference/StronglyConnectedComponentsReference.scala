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
      (-10L, "source"), (0L, "a0"), (1L, "a1"), (2L, "a2"),
      (3L, "bridge1"), (4L, "bridge2"), (5L, "b0"), (6L, "b1"),
      (7L, "b2"), (8L, "sink"), (9L, "self"), (10L, "isolated"),
      (Long.MinValue, "minimum"), (Long.MaxValue, "maximum")), 2),
    sc.parallelize(Seq(
      Edge(-10L, 0L, 1), Edge(0L, 1L, 2), Edge(1L, 2L, 3),
      Edge(2L, 0L, 4), Edge(2L, 3L, 5), Edge(3L, 4L, 6),
      Edge(4L, 5L, 7), Edge(5L, 6L, 8), Edge(6L, 7L, 9),
      Edge(7L, 5L, 10), Edge(7L, 8L, 11), Edge(0L, 1L, 12),
      Edge(9L, 9L, 14),
      Edge(Long.MinValue, Long.MaxValue, 13)), 2), "default")
  val empty = Graph(
    sc.parallelize(Seq.empty[(VertexId, String)], 1),
    sc.parallelize(Seq.empty[Edge[Int]], 1), "default")
  val iterationRows = Seq(1, 2, 5, 10).map { iterations =>
    graphJson(s"iterations_$iterations", graph.ops.stronglyConnectedComponents(iterations))
  }
  val emptyRow = graphJson("empty", empty.ops.stronglyConnectedComponents(1))
  val zeroError = try {
    graph.ops.stronglyConnectedComponents(0)
    "no error"
  } catch {
    case error: Throwable => error.getClass.getName + ":" + error.getMessage
  }
  val out = new PrintWriter("/evidence/strongly-connected-components-results.json")
  out.print(s"{\"iterations\":${iterationRows.mkString("[", ",", "]")}," +
    s"\"empty\":$emptyRow,\"zero_error\":${q(zeroError)}}")
  out.close()
}
System.exit(0)
