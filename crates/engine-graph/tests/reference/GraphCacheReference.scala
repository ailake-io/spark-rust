import java.io.PrintWriter

import org.apache.spark.graphx._
import org.apache.spark.storage.StorageLevel

val graph: Graph[Int, Int] = Graph(
  sc.parallelize(Seq((1L, 1), (2L, 2), (3L, 3))),
  sc.parallelize(Seq(Edge(1L, 2L, 7), Edge(2L, 3L, 8))),
  0)

def state(label: String, target: Graph[Int, Int] = graph): String = {
  val verticesCached = target.vertices.getStorageLevel != StorageLevel.NONE
  val edgesCached = target.edges.getStorageLevel != StorageLevel.NONE
  s"{\"case\":\"$label\",\"verticesCached\":$verticesCached,\"edgesCached\":$edgesCached}"
}

val fromEdgesGraph: Graph[Int, Int] = Graph.fromEdges(
  sc.parallelize(Seq(Edge(1L, 2L, 7), Edge(2L, 3L, 8))), 0)
val fromTuplesGraph: Graph[Int, Int] = Graph.fromEdgeTuples(
  sc.parallelize(Seq((1L, 2L), (2L, 3L))), 0)

val rows = scala.collection.mutable.ArrayBuffer[String](
  state("graph_apply_default"), state("from_edges_default", fromEdgesGraph),
  state("from_edge_tuples_default", fromTuplesGraph))
graph.cache()
rows += state("cache")
graph.unpersistVertices(blocking = true)
rows += state("unpersist_vertices")
graph.unpersist(blocking = true)
rows += state("unpersist_graph")
graph.persist()
rows += state("persist")
graph.unpersist(blocking = true)

val writer = new PrintWriter("/evidence/graph-cache-results.json")
writer.println(rows.mkString("[", ",\n", "]"))
writer.close()
System.exit(0)
