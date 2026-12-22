import org.apache.spark.graphx._
import org.apache.spark.SparkException
import java.io.PrintWriter

{
  def q(s: String): String = "\"" + s.replace("\\", "\\\\").replace("\"", "\\\"") + "\""
  def edgesJson(name: String, result: VertexRDD[Array[Edge[String]]]): String = {
    val values = result.collect().sortBy(_._1)
      .map { case (id, edges) =>
        val sorted = edges.sortBy(e => (e.srcId, e.dstId, e.attr))
          .map(e => s"[${e.srcId},${e.dstId},${q(e.attr)}]").mkString("[", ",", "]")
        s"[$id,$sorted]"
      }.mkString("[", ",", "]")
    s"{\"name\":${q(name)},\"incidentEdges\":$values}"
  }

  val graph = Graph(
    sc.parallelize(Seq(
      (-1L, "negative"), (0L, "zero"), (1L, "one"), (2L, "two"),
      (9L, "isolated"), (Long.MinValue, "minimum")), 2),
    sc.parallelize(Seq(
      Edge(-1L, 0L, "a"), Edge(0L, 1L, "b1"), Edge(0L, 1L, "b2"),
      Edge(1L, -1L, "back"), Edge(1L, 1L, "self"),
      Edge(Long.MinValue, 1L, "extreme")), 2), "default")
  val in = edgesJson("In", graph.ops.collectEdges(EdgeDirection.In))
  val out = edgesJson("Out", graph.ops.collectEdges(EdgeDirection.Out))
  val either = edgesJson("Either", graph.ops.collectEdges(EdgeDirection.Either))
  val bothError = try {
    graph.ops.collectEdges(EdgeDirection.Both)
    "NO_ERROR"
  } catch {
    case e: SparkException => e.getClass.getName + "|" + e.getMessage
  }
  val rows = Seq(in, out, either, s"{\"name\":\"BothError\",\"error\":${q(bothError)}}")
  val file = new PrintWriter("/evidence/collect-edges-results.json")
  file.print(rows.mkString("[", ",", "]"))
  file.close()
}
System.exit(0)
