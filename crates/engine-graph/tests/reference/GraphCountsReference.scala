import org.apache.spark.graphx._
import java.io.PrintWriter

{
  val graph = Graph(
    sc.parallelize(Seq(
      (-2L, "negative"), (0L, "zero"), (1L, "one"), (9L, "isolated"),
      (Long.MinValue, "minimum"), (Long.MaxValue, "maximum")), 2),
    sc.parallelize(Seq(
      Edge(-2L, 0L, 1), Edge(0L, 1L, 2), Edge(0L, 1L, 3),
      Edge(1L, 1L, 4), Edge(Long.MinValue, Long.MaxValue, 5)), 2), "default")
  val empty = Graph(
    sc.parallelize(Seq.empty[(VertexId, String)], 1),
    sc.parallelize(Seq.empty[Edge[Int]], 1), "default")
  val results = Seq(
    s"{\"name\":\"mixed\",\"vertices\":${graph.numVertices},\"edges\":${graph.numEdges}}",
    s"{\"name\":\"empty\",\"vertices\":${empty.numVertices},\"edges\":${empty.numEdges}}")
  val out = new PrintWriter("/evidence/graph-counts-results.json")
  out.print(results.mkString("[", ",", "]"))
  out.close()
}
System.exit(0)
