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

  val vertices = Seq(
    (-3L, -30), (0L, 0), (1L, 10), (2L, 20), (9L, 90),
    (Long.MinValue, -100), (Long.MaxValue, 100))
  val edges = Seq(
    Edge(0L, 1L, 1), Edge(0L, 1L, 2), Edge(1L, 0L, 4), Edge(1L, 0L, 5),
    Edge(-3L, 2L, 10), Edge(2L, -3L, 20), Edge(1L, 1L, 7), Edge(1L, 1L, 8),
    Edge(2L, 9L, 30), Edge(Long.MaxValue, Long.MinValue, 200),
    Edge(Long.MinValue, Long.MaxValue, 100), Edge(0L, 0L, 3))
  val graph = Graph(sc.parallelize(vertices, 2), sc.parallelize(edges, 2), -999)
  val merged = graph.ops.convertToCanonicalEdges(_ + _)
  val noCollision = Graph(
    sc.parallelize(vertices, 2),
    sc.parallelize(Seq(
      Edge(1L, 0L, 4), Edge(1L, 1L, 7),
      Edge(Long.MaxValue, Long.MinValue, 200), Edge(2L, 9L, 30)), 2), -999)
    .ops.convertToCanonicalEdges()
  val empty = Graph(
    sc.parallelize(Seq.empty[(VertexId, Int)], 1),
    sc.parallelize(Seq.empty[Edge[Int]], 1), -999)
    .ops.convertToCanonicalEdges()
  val rows = Seq(
    graphJson("merged_reverse_pairs", merged),
    graphJson("default_without_collisions", noCollision),
    graphJson("empty", empty))
  val out = new PrintWriter("/evidence/canonical-edges-results.json")
  out.print(rows.mkString("[", ",", "]"))
  out.close()
}
System.exit(0)
