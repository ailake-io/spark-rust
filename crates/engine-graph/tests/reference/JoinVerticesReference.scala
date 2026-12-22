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
    sc.parallelize(Seq((-3L, -30), (0L, 0), (1L, 10), (Long.MaxValue, 99)), 2),
    sc.parallelize(Seq(
      Edge(-3L, 0L, "a"), Edge(0L, 1L, "b"), Edge(1L, 1L, "self"),
      Edge(1L, 0L, "back"), Edge(1L, 0L, "parallel")), 2), -999)
  val updates: Seq[(VertexId, Int)] = Seq((0L, 5), (1L, -2), (88L, 1000), (Long.MinValue, 7))
  val joined = graph.joinVertices(sc.parallelize(updates, 2)) {
    (id, old, update) => old + update
  }
  val emptyUpdates = graph.joinVertices(sc.parallelize(Seq.empty[(VertexId, Int)], 2)) {
    (id, old, update) => old + update
  }
  val emptyGraph = Graph(
    sc.parallelize(Seq.empty[(VertexId, Int)], 1),
    sc.parallelize(Seq.empty[Edge[String]], 1), -999)
    .joinVertices(sc.parallelize(Seq((8L, 123)), 1)) { (id, old, update) => old + update }
  val rows = Seq(
    graphJson("joined_updates", joined),
    graphJson("empty_updates", emptyUpdates),
    graphJson("empty_graph", emptyGraph))
  val out = new PrintWriter("/evidence/join-vertices-results.json")
  out.print(rows.mkString("[", ",", "]"))
  out.close()
}
System.exit(0)
