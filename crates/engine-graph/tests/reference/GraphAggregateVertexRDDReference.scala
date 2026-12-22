import org.apache.spark.graphx._
import org.apache.spark.storage.StorageLevel

sc.setLogLevel("ERROR")
def show(label: String, result: VertexRDD[Int]): Unit = {
  val values = result.collect().sortBy(_._1).map { case (id, value) => s"$id:$value" }.mkString(",")
  val partitions = result.partitioner.map(_.numPartitions).getOrElse(-1)
  println(s"AGG_RDD|$label|$values|${result.getNumPartitions}|$partitions|${result.getStorageLevel != StorageLevel.NONE}")
}
val vertices = sc.parallelize(Seq((1L, 10), (2L, 20), (3L, 30), (9L, 90)), 2)
val edges = sc.parallelize(Seq(Edge(1L, 2L, 7), Edge(2L, 3L, 8), Edge(3L, 3L, 9)), 2)
val graph = Graph[Int, Int](vertices, edges, 0)
val sent = graph.aggregateMessages[Int](ctx => {
  ctx.sendToSrc(ctx.attr)
  ctx.sendToDst(ctx.attr * 10)
}, _ + _, TripletFields.All)
show("sent", sent)
val empty = graph.aggregateMessages[Int](_ => (), _ + _, TripletFields.None)
show("empty", empty)
val selected = graph.aggregateMessages[Int](ctx => ctx.sendToSrc(ctx.srcAttr), _ + _, TripletFields.Src)
show("selected", selected)
System.out.flush()
