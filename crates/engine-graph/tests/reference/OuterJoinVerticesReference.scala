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

  val baseVertices = Seq((-3L, -30), (0L, 0), (1L, 10), (Long.MaxValue, 99))
  val baseEdges = Seq(
    Edge(-3L, 0L, "a"), Edge(0L, 1L, "b"), Edge(1L, 1L, "self"),
    Edge(1L, 0L, "back"), Edge(1L, 0L, "parallel"))
  val graph = Graph(sc.parallelize(baseVertices, 2), sc.parallelize(baseEdges, 2), -999)
  val updates: Seq[(VertexId, String)] = Seq(
    (0L, "zero"), (1L, "one"), (88L, "extra"), (Long.MinValue, "minimum"))
  val joined = graph.outerJoinVertices(sc.parallelize(updates, 2)) {
    (id, old, update) => s"$old|${update.getOrElse("NONE")}|$id"
  }
  val emptyUpdates = graph.outerJoinVertices(sc.parallelize(Seq.empty[(VertexId, String)], 2)) {
    (id, old, update) => s"$old|${update.getOrElse("NONE")}|$id"
  }
  val emptyGraph = Graph(
    sc.parallelize(Seq.empty[(VertexId, Int)], 1),
    sc.parallelize(Seq.empty[Edge[String]], 1), -999)
    .outerJoinVertices(sc.parallelize(Seq((8L, "orphan")), 1)) {
      (id, old, update) => s"$old|${update.getOrElse("NONE")}|$id"
    }
  val rows = Seq(graphJson("joined_updates", joined), graphJson("empty_updates", emptyUpdates), graphJson("empty_graph", emptyGraph))
  val out = new PrintWriter("/evidence/outer-join-results.json")
  out.print(rows.mkString("[", ",", "]"))
  out.close()
}
System.exit(0)
