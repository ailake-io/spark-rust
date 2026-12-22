import org.apache.spark.graphx._
import org.apache.spark.SparkException
import java.io.PrintWriter

{
  def q(s: String): String = "\"" + s.replace("\\", "\\\\").replace("\"", "\\\"") + "\""
  def neighborsJson(name: String, result: VertexRDD[Array[VertexId]]): String = {
    val values = result.collect().sortBy(_._1)
      .map { case (id, ids) => s"[$id,${ids.sorted.mkString("[", ",", "]")}]" }
      .mkString("[", ",", "]")
    s"{\"name\":${q(name)},\"neighbors\":$values}"
  }

  val graph = Graph(
    sc.parallelize(Seq(
      (-1L, "negative"), (0L, "zero"), (1L, "one"), (2L, "two"),
      (9L, "isolated"), (Long.MinValue, "minimum")), 2),
    sc.parallelize(Seq(
      Edge(-1L, 0L, 1), Edge(0L, 1L, 2), Edge(0L, 1L, 3),
      Edge(1L, -1L, 4), Edge(1L, 1L, 5), Edge(1L, 2L, 6),
      Edge(Long.MinValue, 1L, 7)), 2), "default")
  val in = neighborsJson("In", graph.ops.collectNeighborIds(EdgeDirection.In))
  val out = neighborsJson("Out", graph.ops.collectNeighborIds(EdgeDirection.Out))
  val either = neighborsJson("Either", graph.ops.collectNeighborIds(EdgeDirection.Either))
  val bothError = try {
    graph.ops.collectNeighborIds(EdgeDirection.Both)
    "NO_ERROR"
  } catch {
    case e: SparkException => e.getClass.getName + "|" + e.getMessage
  }
  val rows = Seq(in, out, either, s"{\"name\":\"BothError\",\"error\":${q(bothError)}}")
  val file = new PrintWriter("/evidence/collect-neighbor-ids-results.json")
  file.print(rows.mkString("[", ",", "]"))
  file.close()
}
System.exit(0)
