import org.apache.spark.graphx._
import org.apache.spark.graphx.impl.VertexRDDImpl
import org.apache.spark.rdd.RDD

sc.setLogLevel("ERROR")

def edgeRows(graph: Graph[Int, Int]): String = {
  graph.edges.mapPartitionsWithIndex((pid, iter) =>
    Iterator(pid -> iter.map(edge => s"${edge.srcId},${edge.dstId},${edge.attr}").mkString(";")))
    .collect().toSeq.sortBy(_._1).map { case (pid, rows) => s"$pid:$rows" }.mkString("|")
}

def shipped(graph: Graph[Int, Int], src: Boolean, dst: Boolean): String = {
  val impl = graph.vertices.asInstanceOf[VertexRDDImpl[Int]]
  val method = impl.getClass.getMethods.find(_.getName == "shipVertexAttributes").get
  val blocks = method.invoke(impl, Boolean.box(src), Boolean.box(dst))
    .asInstanceOf[RDD[(Int, Any)]]
  blocks.collect().toSeq.flatMap { case (pid, block) =>
    val iteratorMethod = block.getClass.getMethods.find(_.getName == "iterator").get
    iteratorMethod.invoke(block).asInstanceOf[Iterator[(Long, Int)]]
      .map { case (id, value) => s"$pid,$id,$value" }.toSeq
  }.sorted.mkString(";")
}

def emit(label: String, graph: Graph[Int, Int]): Unit = {
  val vertexPartitions = graph.vertices.partitioner.map(_.numPartitions).getOrElse(-1)
  println(s"META|$label|vertices=${graph.vertices.getNumPartitions}|vertexPartitioner=$vertexPartitions|edges=${graph.edges.getNumPartitions}")
  println(s"GRAPH|$label|${edgeRows(graph)}")
  println(s"ROUTE_SRC|$label|${shipped(graph, true, false)}")
  println(s"ROUTE_DST|$label|${shipped(graph, false, true)}")
}

val edges = Seq(
  Edge(1L, 2L, 1), Edge(1L, 2L, 2), Edge(2L, 2L, 3),
  Edge(2L, 3L, 4), Edge(3L, 1L, 5), Edge(4L, 1L, 6))
val graph = Graph.fromEdges(sc.parallelize(edges, 4), -1)
  .partitionBy(PartitionStrategy.EdgePartition1D, 4)
val canonical = graph.convertToCanonicalEdges(_ + _)
val graphThreeVertexPartitions = Graph.fromEdges(sc.parallelize(edges, 3), -1)
  .partitionBy(PartitionStrategy.EdgePartition1D, 4)
val canonicalThreeVertexPartitions = graphThreeVertexPartitions.convertToCanonicalEdges(_ + _)
val pairPartitioner = new org.apache.spark.HashPartitioner(4)
println("PAIR_PARTITIONS|" + Seq((1L, 2L), (1L, 3L), (2L, 2L), (2L, 3L), (4L, 1L))
  .map { case key @ (src, dst) => s"$src,$dst:${pairPartitioner.getPartition(key)}" }.mkString(";"))

emit("source", graph)
emit("canonical", canonical)
emit("source_3x4", graphThreeVertexPartitions)
emit("canonical_3x4", canonicalThreeVertexPartitions)
System.out.flush()
