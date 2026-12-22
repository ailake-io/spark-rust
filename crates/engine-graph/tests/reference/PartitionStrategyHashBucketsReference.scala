import org.apache.spark.graphx._
import java.io.PrintWriter

{
  val edgePairs = Seq(
    (Long.MinValue, 0L), (Long.MinValue, 1L), (0L, Long.MinValue),
    (Long.MinValue, Long.MaxValue), (Long.MaxValue, Long.MinValue),
    (-1L, Long.MinValue), (Long.MinValue, -1L), (1L, Long.MaxValue),
    (Long.MaxValue, 1L), (0L, 1L), (1L, 0L))
  val edges = edgePairs.zipWithIndex.map { case ((src, dst), tag) => Edge(src, dst, tag) }
  val strategies = Seq(
    "EdgePartition1D" -> PartitionStrategy.EdgePartition1D,
    "EdgePartition2D" -> PartitionStrategy.EdgePartition2D,
    "RandomVertexCut" -> PartitionStrategy.RandomVertexCut,
    "CanonicalRandomVertexCut" -> PartitionStrategy.CanonicalRandomVertexCut)

  def rows(strategy: PartitionStrategy, partitions: Int): String = {
    val graph = Graph.fromEdges(sc.parallelize(edges, 2), "default")
      .partitionBy(strategy, partitions)
    graph.edges.mapPartitionsWithIndex { (pid, iterator) =>
      iterator.map(edge => s"[$pid,${edge.srcId},${edge.dstId},${edge.attr}]")
    }.collect().sorted.mkString("[", ",", "]")
  }

  val result = strategies.map { case (name, strategy) =>
    s"\"$name\":[${(3 to 5 by 2).map(n => s"{\"partitions\":$n,\"edges\":${rows(strategy, n)}}").mkString(",")}]"
  }.mkString("{", ",", "}")
  val out = new PrintWriter("/evidence/partition-strategy-hash-buckets.json")
  out.print(result)
  out.close()
}
System.exit(0)
