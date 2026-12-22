import org.apache.spark.graphx._
import org.apache.spark.graphx.impl.VertexRDDImpl
import org.apache.spark.rdd.RDD

val rawEdges = Seq(
  Edge(1L, 2L, 1), Edge(1L, 2L, 2), Edge(2L, 2L, 3), Edge(2L, 3L, 4),
  Edge(Long.MinValue, 1L, 5), Edge(99L, 1L, 6), Edge(3L, 99L, 7))
val graph = Graph.fromEdges(sc.parallelize(rawEdges, 3), -1)
  .partitionBy(PartitionStrategy.EdgePartition1D, 5)
val vertices = VertexRDD(sc.parallelize(
  Seq((1L, 10), (2L, 20), (3L, 30), (10L, 100)), 3))
val withEdges = vertices.withEdges(graph.edges)

def shippedIds(rdd: VertexRDD[Int]): Seq[(Int, Seq[Long])] = {
  val impl = rdd.asInstanceOf[VertexRDDImpl[Int]]
  val method = impl.getClass.getMethods.find(_.getName == "shipVertexIds").get
  val blocks = method.invoke(impl).asInstanceOf[RDD[(Int, Array[Long])]]
  blocks.collect().toSeq.groupBy(_._1).toSeq.sortBy(_._1).map { case (pid, parts) =>
    (pid, parts.iterator.flatMap(_._2).toSeq.distinct.sorted)
  }
}

def show(name: String, rdd: VertexRDD[Int]): Unit = {
  println(name + "=" + shippedIds(rdd).map { case (pid, ids) => s"$pid:[${ids.mkString(",")}]" }.mkString(";"))
}
show("forward", withEdges)
show("reverse", withEdges.reverseRoutingTables())
show("filtered", withEdges.filter { case (id, _) => id != 2L })
val emptyEdges = EdgeRDD.fromEdges[Int, Int](sc.parallelize(Seq.empty[Edge[Int]], 1))
show("empty_edges", vertices.withEdges(emptyEdges))
