import org.apache.spark.graphx._
import org.apache.spark.storage.StorageLevel

sc.setLogLevel("ERROR")
def cached(level: StorageLevel): Boolean = level != StorageLevel.NONE
def show(label: String, graph: Graph[_, _]): Unit = {
  println(s"SHARED_CACHE|$label|${cached(graph.vertices.getStorageLevel)}|${cached(graph.edges.getStorageLevel)}")
}
def freshEdges(): Graph[Int, Int] = Graph.fromEdges(
  sc.parallelize(Seq(Edge(1L, 2L, 7), Edge(2L, 3L, 8)), 2), 0)

val sameVertexSource = freshEdges()
val sameVertexResult = sameVertexSource.mapVertices((_, value) => value + 1)
show("map_vertices_same_source", sameVertexSource)
show("map_vertices_same_result", sameVertexResult)

val changedVertexSource = freshEdges()
val changedVertexResult = changedVertexSource.mapVertices((_, value) => value.toString)
show("map_vertices_changed_source", changedVertexSource)
show("map_vertices_changed_result", changedVertexResult)

val tripletSource = freshEdges()
val tripletResult = tripletSource.mapTriplets(triplet => triplet.attr + 1)
show("map_triplets_source", tripletSource)
show("map_triplets_result", tripletResult)
tripletResult.unpersistVertices(true)
show("map_triplets_after_result_unpersist_vertices", tripletSource)

val selectedTripletSource = freshEdges()
val selectedTripletResult = selectedTripletSource.mapTriplets(
  (triplet: EdgeTriplet[Int, Int]) => triplet.attr + 1, TripletFields.Src)
show("map_triplets_fields_source", selectedTripletSource)
show("map_triplets_fields_result", selectedTripletResult)

val edgeSource = freshEdges()
val edgeResult = edgeSource.mapEdges(edge => edge.attr + 1)
show("map_edges_source", edgeSource)
show("map_edges_result", edgeResult)
edgeResult.cache()
show("map_edges_after_result_cache_source", edgeSource)
show("map_edges_after_result_cache_result", edgeResult)
edgeResult.unpersistVertices(true)
show("map_edges_after_result_unpersist_vertices_source", edgeSource)

val aliasSource = freshEdges()
val alias = aliasSource
alias.cache()
show("clone_after_cache_source", aliasSource)
alias.unpersistVertices(true)
show("clone_after_unpersist_vertices_source", aliasSource)
alias.unpersist(true)
show("clone_after_unpersist_source", aliasSource)

System.out.flush()
