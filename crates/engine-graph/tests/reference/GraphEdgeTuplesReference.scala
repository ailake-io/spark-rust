import org.apache.spark.graphx._
import java.io.PrintWriter

{
  def q(s: String): String = "\"" + s.replace("\\", "\\\\").replace("\"", "\\\"") + "\""
  def vertexRows(graph: Graph[String, Int]): String =
    graph.vertices.collect().sortBy(_._1)
      .map { case (id, attr) => s"[$id,${q(attr)}]" }.mkString("[", ",", "]")
  def edgeRows(graph: Graph[String, Int]): String =
    graph.edges.collect().sortBy(edge => (edge.srcId, edge.dstId, edge.attr))
      .map(edge => s"[${edge.srcId},${edge.dstId},${edge.attr}]")
      .mkString("[", ",", "]")
  def graphRows(graph: Graph[String, Int]): String =
    s"{\"vertices\":${vertexRows(graph)},\"edges\":${edgeRows(graph)}}"

  val rawEdges = Seq(
    (1L, 2L), (1L, 2L), (2L, 1L), (2L, 2L), (2L, 2L),
    (Long.MinValue, 9L), (9L, -1L), (9L, -1L))
  def build(strategy: Option[PartitionStrategy]): Graph[String, Int] =
    Graph.fromEdgeTuples(sc.parallelize(rawEdges, 3), "default", strategy)

  val edgePartition1D = build(Some(PartitionStrategy.EdgePartition1D))
  val edgePartition2D = build(Some(PartitionStrategy.EdgePartition2D))
  val randomVertexCut = build(Some(PartitionStrategy.RandomVertexCut))
  val canonicalRandomVertexCut = build(Some(PartitionStrategy.CanonicalRandomVertexCut))
  val emptyNone = Graph.fromEdgeTuples(
    sc.parallelize(Seq.empty[(VertexId, VertexId)], 1), "default", None)
  val emptyUnique = Graph.fromEdgeTuples(
    sc.parallelize(Seq.empty[(VertexId, VertexId)], 1), "default",
    Some(PartitionStrategy.EdgePartition1D))

  val result = s"{\"none\":${graphRows(build(None))}," +
    s"\"unique\":{\"EdgePartition1D\":${graphRows(edgePartition1D)}," +
    s"\"EdgePartition2D\":${graphRows(edgePartition2D)}," +
    s"\"RandomVertexCut\":${graphRows(randomVertexCut)}," +
    s"\"CanonicalRandomVertexCut\":${graphRows(canonicalRandomVertexCut)}}," +
    s"\"empty_none\":${graphRows(emptyNone)}," +
    s"\"empty_unique\":${graphRows(emptyUnique)}}"
  val out = new PrintWriter("/evidence/graph-edge-tuples.json")
  out.print(result)
  out.close()
}
System.exit(0)
