import org.apache.spark.graphx._
import org.apache.spark.storage.StorageLevel

sc.setCheckpointDir("/evidence/spark-checkpoints")
val vertices = sc.parallelize(Seq((1L, 10), (2L, 20), (3L, 30), (99L, 990)), 3)
val edges = sc.parallelize(Seq(Edge(1L, 2L, 7), Edge(2L, 3L, 8)), 2)
val graph = Graph(vertices, edges, -1).persist(StorageLevel.MEMORY_ONLY)

def state(label: String): Unit = {
  println(s"$label checkpointed=${graph.isCheckpointed} files=${graph.getCheckpointFiles.size}")
}
state("initial")
graph.checkpoint()
state("marked")
println("edgeCount=" + graph.edges.count())
state("edges_materialized")
println("vertexCount=" + graph.vertices.count())
state("both_materialized")
println("files=" + graph.getCheckpointFiles.map(_.split('/').takeRight(2).mkString("/")).sorted.mkString(";"))
