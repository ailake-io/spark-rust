import org.apache.spark.graphx._
import org.apache.spark.storage.StorageLevel

sc.setLogLevel("ERROR")
def cached(level: StorageLevel): Boolean = level != StorageLevel.NONE
def show(label: String, graph: Graph[_, _]): Unit = {
  println(s"JOIN_CACHE|$label|${cached(graph.vertices.getStorageLevel)}|${cached(graph.edges.getStorageLevel)}")
}
def freshEdges(): Graph[Int, Int] = Graph.fromEdges(
  sc.parallelize(Seq(Edge(1L, 2L, 7), Edge(2L, 3L, 8)), 2), 0)
def updates(): org.apache.spark.rdd.RDD[(Long, Int)] =
  sc.parallelize(Seq((1L, 10), (99L, 90)), 2)

val outerSameSource = freshEdges()
val outerSameResult = outerSameSource.outerJoinVertices(updates()) {
  (_, value, update) => update.getOrElse(value)
}
show("outer_same_source", outerSameSource)
show("outer_same_result", outerSameResult)

val outerChangedSource = freshEdges()
val outerChangedResult = outerChangedSource.outerJoinVertices(updates()) {
  (_, value, update) => update.fold(value.toString)(_.toString)
}
show("outer_changed_source", outerChangedSource)
show("outer_changed_result", outerChangedResult)

val joinSource = freshEdges()
val joinResult = joinSource.joinVertices(updates()) { (_, value, update) => value + update }
show("join_source", joinSource)
show("join_result", joinResult)

System.out.flush()
