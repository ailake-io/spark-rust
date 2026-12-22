import org.apache.spark.graphx._
import java.io.PrintWriter

{
  def q(s: String): String = "\"" + s.replace("\\", "\\\\").replace("\"", "\\\"") + "\""
  val vertices = Seq((-2L, -20), (0L, 0), (2L, 20), (9L, 90), (Long.MaxValue, 99))
  val edges = Seq(
    Edge(-2L, 0L, "a"), Edge(-2L, 0L, "b"), Edge(0L, 0L, "self"),
    Edge(2L, -2L, "back"), Edge(Long.MaxValue, 0L, "extreme"))
  val graph = Graph(sc.parallelize(vertices, 2), sc.parallelize(edges, 2), -999)
  val directions = Seq(("in", EdgeDirection.In), ("out", EdgeDirection.Out), ("either", EdgeDirection.Either))
  val rows = directions.map { case (name, direction) =>
    val neighbors = graph.collectNeighbors(direction).collect().sortBy(_._1).map { case (id, values) =>
      val pairs = values.toSeq.sortBy(p => (p._1, p._2)).map { case (neighbor, attr) => s"[$neighbor,$attr]" }.mkString("[", ",", "]")
      s"[$id,$pairs]"
    }.mkString("[", ",", "]")
    s"{\"name\":${q(name)},\"neighbors\":$neighbors}"
  }
  val bothError = try {
    graph.collectNeighbors(EdgeDirection.Both)
    "{\"error\":\"no error\",\"message\":\"\"}"
  } catch { case e: Exception =>
    s"{\"error\":${q(e.getClass.getName)},\"message\":${q(Option(e.getMessage).getOrElse(""))}}"
  }
  val out = new PrintWriter("/evidence/collect-neighbors-results.json")
  out.print(s"{\"directions\":${rows.mkString("[", ",", "]")},\"bothError\":$bothError}")
  out.close()
}
System.exit(0)
