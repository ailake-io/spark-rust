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

  val base = Graph(
    sc.parallelize(Seq((-1L, 10), (0L, 20), (1L, 30), (2L, 40)), 2),
    sc.parallelize(Seq(
      Edge(-1L, 0L, "a"), Edge(0L, 1L, "b1"), Edge(0L, 1L, "b2"),
      Edge(1L, -1L, "back"), Edge(1L, 1L, "self"), Edge(1L, 2L, "drop"),
      Edge(2L, 0L, "reverse-only")), 2), -999)
  val other = Graph(
    sc.parallelize(Seq((-1L, "x"), (0L, "y"), (1L, "z"), (2L, "w"), (9L, "extra")), 2),
    sc.parallelize(Seq(
      Edge(-1L, 0L, 777), Edge(0L, 1L, 888), Edge(1L, -1L, 999),
      Edge(1L, 1L, 111), Edge(9L, 9L, 222), Edge(0L, -1L, 333),
      Edge(0L, 2L, 444)), 2), "default")
  val emptyEdgeMask = Graph(
    sc.parallelize(Seq((0L, "only")), 1),
    sc.parallelize(Seq.empty[Edge[Int]], 2), "default")
  val partitionedBase = base.partitionBy(PartitionStrategy.RandomVertexCut, 2)
  val partitionedOther = other.partitionBy(PartitionStrategy.RandomVertexCut, 2)
  val rows = Seq(
    graphJson("intersection", partitionedBase.mask(partitionedOther)),
    graphJson("vertex_only", base.partitionBy(PartitionStrategy.RandomVertexCut, 2)
      .mask(emptyEdgeMask)))
  val out = new PrintWriter("/evidence/mask-results.json")
  out.print(rows.mkString("[", ",", "]"))
  out.close()
}
System.exit(0)
