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
    (Long.MinValue, "minimum"), (-1L, "negative"), (0L, "zero"), (1L, "one"),
    (2L, "two"), (Long.MaxValue, "maximum"), (99L, "isolated"))
  val edges = Seq(
    Edge(-1L, 0L, 2), Edge(-1L, 0L, 3), Edge(0L, -1L, 4), Edge(0L, -1L, 5),
    Edge(0L, 0L, 7), Edge(0L, 0L, 8), Edge(1L, 2L, 10),
    Edge(2L, 1L, -4), Edge(2L, 1L, 1),
    Edge(Long.MinValue, Long.MaxValue, 100), Edge(Long.MinValue, Long.MaxValue, -40))
  val graph = Graph(sc.parallelize(vertices, 2), sc.parallelize(edges, 2), "default")
  val grouped = Seq(1, 2, 5).map { partitions =>
    graphJson(s"partitions_$partitions",
      graph.partitionBy(PartitionStrategy.RandomVertexCut, partitions).groupEdges(_ + _))
  }
  val empty = Graph(
    sc.parallelize(Seq.empty[(VertexId, String)], 1),
    sc.parallelize(Seq.empty[Edge[Int]], 1), "default")
    .partitionBy(PartitionStrategy.RandomVertexCut, 1)
    .groupEdges(_ + _)
  val rows = grouped :+ graphJson("empty", empty)
  val out = new PrintWriter("/evidence/group-edges-results.json")
  out.print(rows.mkString("[", ",", "]"))
  out.close()
}
System.exit(0)
