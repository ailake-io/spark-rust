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
  println(s"GRAPH|$label|${edgeRows(graph)}")
  println(s"ROUTE_SRC|$label|${shipped(graph, true, false)}")
  println(s"ROUTE_DST|$label|${shipped(graph, false, true)}")
}

val edges = Seq(
  Edge(1L, 2L, 1), Edge(1L, 2L, 2), Edge(2L, 2L, 3),
  Edge(2L, 3L, 4), Edge(3L, 1L, 5), Edge(4L, 1L, 6))
val graph = Graph.fromEdges(sc.parallelize(edges, 3), -1)
  .partitionBy(PartitionStrategy.EdgePartition1D, 4)
val subgraph = graph.subgraph(epred = triplet => triplet.attr % 2 == 0,
  vpred = (id, _) => id != 3L)
val maskOther = Graph.fromEdges(sc.parallelize(Seq(Edge(1L, 2L, 0), Edge(2L, 3L, 0)), 2), -1)
  .partitionBy(PartitionStrategy.EdgePartition1D, 4)
val masked = graph.mask(maskOther)
val grouped = graph.groupEdges(_ + _)

emit("base", graph)
emit("reverse", graph.reverse)
emit("subgraph", subgraph)
emit("mask", masked)
emit("group", grouped)
System.out.flush()
