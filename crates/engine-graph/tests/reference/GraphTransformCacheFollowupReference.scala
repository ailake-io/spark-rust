import org.apache.spark.graphx._
import org.apache.spark.storage.StorageLevel

sc.setLogLevel("ERROR")
def cached(level: StorageLevel): Boolean = level != StorageLevel.NONE
def show(label: String, graph: Graph[_, _]): Unit = {
  println(s"TRANSFORM_CACHE|$label|${cached(graph.vertices.getStorageLevel)}|${cached(graph.edges.getStorageLevel)}")
}
def fresh(): Graph[Int, Int] = Graph.fromEdges(
  sc.parallelize(Seq(Edge(1L, 2L, 7), Edge(2L, 3L, 8), Edge(3L, 3L, 9)), 2), 0)
def uncachedEdges(): Graph[Int, Int] = fresh().mapEdges(edge => edge.attr + 1)

val reverseSource = fresh()
val reverseResult = reverseSource.reverse
show("reverse_source", reverseSource)
show("reverse_result", reverseResult)
reverseResult.cache()
show("reverse_after_result_cache_source", reverseSource)
show("reverse_after_result_cache_result", reverseResult)
reverseResult.unpersistVertices(true)
show("reverse_after_result_unpersist_vertices_source", reverseSource)

val maskSource = fresh()
val maskOther = fresh().subgraph(epred = edge => edge.dstId != 3L)
val maskResult = maskSource.mask(maskOther)
show("mask_source", maskSource)
show("mask_other", maskOther)
show("mask_result", maskResult)
maskResult.cache()
show("mask_after_result_cache_source", maskSource)
show("mask_after_result_cache_other", maskOther)
show("mask_after_result_cache_result", maskResult)
maskResult.unpersistVertices(true)
show("mask_after_result_unpersist_vertices_source", maskSource)
show("mask_after_result_unpersist_vertices_other", maskOther)

val filterSource = fresh()
val filterResult = filterSource.filter(
  (g: Graph[Int, Int]) => g,
  (edge: EdgeTriplet[Int, Int]) => edge.attr > 0,
  (_: VertexId, vertex: Int) => vertex >= 0)
show("filter_source", filterSource)
show("filter_result", filterResult)

val filterUncachedEdgeSource = uncachedEdges()
show("filter_uncached_edges_before", filterUncachedEdgeSource)
val filterUncachedEdgeResult = filterUncachedEdgeSource.filter(
  (g: Graph[Int, Int]) => g,
  (edge: EdgeTriplet[Int, Int]) => edge.attr > 0,
  (_: VertexId, vertex: Int) => vertex >= 0)
show("filter_uncached_edges_after_source", filterUncachedEdgeSource)
show("filter_uncached_edges_result", filterUncachedEdgeResult)

val subgraphUncachedEdgeSource = uncachedEdges()
val subgraphUncachedEdgeResult = subgraphUncachedEdgeSource.subgraph(epred = edge => edge.attr > 0)
show("subgraph_uncached_edges_source", subgraphUncachedEdgeSource)
show("subgraph_uncached_edges_result", subgraphUncachedEdgeResult)

System.out.flush()
