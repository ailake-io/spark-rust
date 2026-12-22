import org.apache.spark.graphx._
import java.io.PrintWriter

{
  def degreeJson(name: String, values: Array[(VertexId, Int)]): String = {
    val rows = values.sortBy(_._1).map { case (id, count) => s"[$id,$count]" }
      .mkString("[", ",", "]")
    s"{\"name\":\"$name\",\"degrees\":$rows}"
  }

  val graph = Graph(
    sc.parallelize(Seq(
      (-1L, "negative"), (0L, "zero"), (1L, "one"), (2L, "two"),
      (9L, "isolated"), (Long.MinValue, "minimum")), 2),
    sc.parallelize(Seq(
      Edge(-1L, 0L, 1), Edge(0L, 1L, 2), Edge(0L, 1L, 3),
      Edge(1L, -1L, 4), Edge(1L, 1L, 5), Edge(1L, 2L, 6),
      Edge(Long.MinValue, 1L, 7)), 2), "default")
  val empty = Graph(
    sc.parallelize(Seq.empty[(VertexId, String)], 1),
    sc.parallelize(Seq.empty[Edge[Int]], 1), "default")
  val rows = Seq(
    degreeJson("in", graph.ops.inDegrees.collect()),
    degreeJson("out", graph.ops.outDegrees.collect()),
    degreeJson("total", graph.ops.degrees.collect()),
    degreeJson("empty_in", empty.ops.inDegrees.collect()),
    degreeJson("empty_out", empty.ops.outDegrees.collect()),
    degreeJson("empty_total", empty.ops.degrees.collect()))
  val file = new PrintWriter("/evidence/degrees-results.json")
  file.print(rows.mkString("[", ",", "]"))
  file.close()
}
System.exit(0)
