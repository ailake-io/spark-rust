import org.apache.spark.graphx._
import org.apache.spark.storage.StorageLevel
import org.apache.spark.rdd.RDD

sc.setLogLevel("ERROR")
def cached(level: StorageLevel): Boolean = level != StorageLevel.NONE
def showGraph(label: String, graph: Graph[_, _]): Unit = {
  println(s"AGG_CACHE|$label|${cached(graph.vertices.getStorageLevel)}|${cached(graph.edges.getStorageLevel)}")
}
def showResult(label: String, result: RDD[_]): Unit = {
  println(s"AGG_CACHE|${label}_result|${cached(result.getStorageLevel)}")
}
def fresh(): Graph[Int, Int] = Graph.fromEdges(
  sc.parallelize(Seq(Edge(1L, 2L, 7), Edge(2L, 3L, 8), Edge(3L, 3L, 9)), 2), 0)

def message(ctx: EdgeContext[Int, Int, Int]): Unit = {
  ctx.sendToSrc(1)
  ctx.sendToDst(1)
}

val aggregateSource = fresh()
val aggregateResult = aggregateSource.aggregateMessages[Int](message, _ + _, TripletFields.None)
showGraph("aggregate_source", aggregateSource)
showResult("aggregate", aggregateResult)

val fieldsSource = fresh().mapEdges(edge => edge.attr + 1)
val fieldsResult = fieldsSource.aggregateMessages[Int](message, _ + _, TripletFields.None)
showGraph("aggregate_uncached_edges_source", fieldsSource)
showResult("aggregate_uncached_edges", fieldsResult)

val inSource = fresh()
val inResult = new GraphOps(inSource).inDegrees
showGraph("in_degrees_source", inSource)
showResult("in_degrees", inResult)
val outSource = fresh()
val outResult = new GraphOps(outSource).outDegrees
showGraph("out_degrees_source", outSource)
showResult("out_degrees", outResult)
val degreeSource = fresh()
val degreeResult = new GraphOps(degreeSource).degrees
showGraph("degrees_source", degreeSource)
showResult("degrees", degreeResult)

val neighborsSource = fresh()
val neighborsResult = new GraphOps(neighborsSource).collectNeighbors(EdgeDirection.Out)
showGraph("collect_neighbors_source", neighborsSource)
showResult("collect_neighbors", neighborsResult)
val idsSource = fresh()
val idsResult = new GraphOps(idsSource).collectNeighborIds(EdgeDirection.Either)
showGraph("collect_neighbor_ids_source", idsSource)
showResult("collect_neighbor_ids", idsResult)
val edgesSource = fresh()
val edgesResult = new GraphOps(edgesSource).collectEdges(EdgeDirection.In)
showGraph("collect_edges_source", edgesSource)
showResult("collect_edges", edgesResult)

val aggregateFieldsSource = fresh()
val aggregateFieldsResult = aggregateFieldsSource.aggregateMessages[Int](message, _ + _, TripletFields.Src)
showGraph("aggregate_fields_source", aggregateFieldsSource)
showResult("aggregate_fields", aggregateFieldsResult)

val neighborsBothSource = fresh()
try new GraphOps(neighborsBothSource).collectNeighbors(EdgeDirection.Both) catch { case _: Exception => () }
showGraph("collect_neighbors_both_error_source", neighborsBothSource)
val idsBothSource = fresh()
try new GraphOps(idsBothSource).collectNeighborIds(EdgeDirection.Both) catch { case _: Exception => () }
showGraph("collect_neighbor_ids_both_error_source", idsBothSource)
val edgesBothSource = fresh()
try new GraphOps(edgesBothSource).collectEdges(EdgeDirection.Both) catch { case _: Exception => () }
showGraph("collect_edges_both_error_source", edgesBothSource)

System.out.flush()
