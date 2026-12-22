import org.apache.spark.graphx._
import org.apache.spark.graphx.impl.VertexRDDImpl
import org.apache.spark.rdd.RDD

val rawEdges = Seq(
  Edge(1L, 2L, 1), Edge(1L, 2L, 2), Edge(2L, 2L, 3), Edge(2L, 3L, 4),
  Edge(Long.MinValue, 1L, 5), Edge(99L, 1L, 6), Edge(3L, 99L, 7))
val graph = Graph.fromEdges(sc.parallelize(rawEdges, 3), -1)
  .partitionBy(PartitionStrategy.EdgePartition1D, 4)
val vertices = VertexRDD(sc.parallelize(
  Seq((1L, 10), (2L, 20), (3L, 30), (10L, 100)), 3))
val withEdges = vertices.withEdges(graph.edges)

def routed(rdd: VertexRDD[Int], src: Boolean, dst: Boolean): Seq[(Int, Long, Int)] = {
  val impl = rdd.asInstanceOf[VertexRDDImpl[Int]]
  val method = impl.getClass.getMethods.find(_.getName == "shipVertexAttributes").get
  val blocks = method.invoke(impl, Boolean.box(src), Boolean.box(dst))
    .asInstanceOf[RDD[(Int, Any)]]
  blocks.collect().toSeq.flatMap { case (pid, block) =>
    val iteratorMethod = block.getClass.getMethods.find(_.getName == "iterator").get
    iteratorMethod.invoke(block).asInstanceOf[Iterator[(Long, Int)]]
      .map { case (id, value) => (pid, id, value) }.toSeq
  }.sortBy(identity)
}

def emit(name: String, rdd: VertexRDD[Int]): Unit = {
  println(s"$name src=" + routed(rdd, true, false).mkString(";"))
  println(s"$name dst=" + routed(rdd, false, true).mkString(";"))
  println(s"$name all=" + routed(rdd, true, true).mkString(";"))
}

println("edge partitions=" + graph.edges.mapPartitionsWithIndex(
  (pid, iter) => Iterator(pid -> iter.map(e => (e.srcId, e.dstId, e.attr)).toList))
  .collect().toSeq.sortBy(_._1).mkString(";"))
emit("forward", withEdges)
emit("reverse", withEdges.reverseRoutingTables())
emit("filtered", withEdges.filter { case (id, _) => id != 2L })
