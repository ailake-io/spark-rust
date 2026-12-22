import org.apache.spark.graphx._
import org.apache.spark.storage.StorageLevel

sc.setLogLevel("ERROR")
def cached(level: StorageLevel): Boolean = level != StorageLevel.NONE
def show(label: String, graph: Graph[_, _]): Unit = {
  println(s"STRUCT_CACHE|$label|${cached(graph.vertices.getStorageLevel)}|${cached(graph.edges.getStorageLevel)}")
}
def fresh(): Graph[Int, Int] = Graph.fromEdges(
  sc.parallelize(Seq(Edge(1L, 2L, 7), Edge(1L, 2L, 3), Edge(2L, 1L, 8), Edge(2L, 2L, 9)), 2), 0)

val groupSource = fresh()
val groupResult = groupSource.groupEdges(_ + _)
show("group_source", groupSource)
show("group_result", groupResult)

val groupAliasSource = fresh()
val groupAliasResult = groupAliasSource.groupEdges(_ + _)
groupAliasResult.cache()
show("group_after_result_cache_source", groupAliasSource)
show("group_after_result_cache_result", groupAliasResult)
groupAliasResult.unpersistVertices(true)
show("group_after_result_unpersist_vertices_source", groupAliasSource)

val subgraphSource = fresh()
val subgraphResult = subgraphSource.subgraph(epred = edge => edge.attr >= 0)
show("subgraph_source", subgraphSource)
show("subgraph_result", subgraphResult)

val removeSource = fresh()
val removeResult = removeSource.removeSelfEdges()
show("remove_self_source", removeSource)
show("remove_self_result", removeResult)

val canonicalSource = fresh()
val canonicalResult = canonicalSource.convertToCanonicalEdges(_ + _)
show("canonical_source", canonicalSource)
show("canonical_result", canonicalResult)

System.out.flush()
