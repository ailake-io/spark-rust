import java.io.PrintWriter

import org.apache.spark.graphx.{VertexRDD, VertexId}
import org.apache.spark.rdd.RDD

def pairs(values: Seq[(VertexId, Int)]): String =
  values.sortBy(_._1).map { case (id, value) => s"[$id,$value]" }.mkString("[", ",", "]")

def joinedValue(id: VertexId, old: Int, update: Option[Int]): Int =
  update.map(value => old * 100 + value).getOrElse(-old)

def probeRDD(
    label: String,
    baseRows: Seq[(VertexId, Int)],
    updates: Seq[(VertexId, Int)],
    basePartitions: Int = 3,
    updatePartitions: Int = 2): String = {
  try {
    val base = VertexRDD(sc.parallelize(baseRows, basePartitions))
    val other: RDD[(VertexId, Int)] = sc.parallelize(updates, updatePartitions)
    val result = base.leftJoin(other)(joinedValue)
    val output = pairs(result.collect().toSeq)
    val hashPartitions = result.partitioner.map(_.numPartitions).getOrElse(-1)
    s"{\"case\":\"$label\",\"base\":${pairs(baseRows)},\"updates\":${pairs(updates)},\"vertices\":$output,\"partitions\":${result.partitions.length},\"hashPartitions\":$hashPartitions}"
  } catch {
    case error: Throwable =>
      val message = Option(error.getMessage).getOrElse("").replace("\"", "\\\"")
      s"{\"case\":\"$label\",\"exceptionClass\":\"${error.getClass.getSimpleName}\",\"message\":\"$message\"}"
  }
}

def probeVertexRDD(
    label: String,
    baseRows: Seq[(VertexId, Int)],
    updates: Seq[(VertexId, Int)],
    basePartitions: Int = 3): String = {
  try {
    val base = VertexRDD(sc.parallelize(baseRows, basePartitions))
    val updateMap = updates.toMap
    val other = base.filter { case (id, _) => updateMap.contains(id) }
      .mapValues((id, _) => updateMap(id))
    val result = base.leftZipJoin(other)(joinedValue)
    val output = pairs(result.collect().toSeq)
    val hashPartitions = result.partitioner.map(_.numPartitions).getOrElse(-1)
    s"{\"case\":\"$label\",\"base\":${pairs(baseRows)},\"updates\":${pairs(updates)},\"vertices\":$output,\"partitions\":${result.partitions.length},\"hashPartitions\":$hashPartitions}"
  } catch {
    case error: Throwable =>
      val message = Option(error.getMessage).getOrElse("").replace("\"", "\\\"")
      s"{\"case\":\"$label\",\"exceptionClass\":\"${error.getClass.getSimpleName}\",\"message\":\"$message\"}"
  }
}

val base = Seq((1L, 10), (2L, 20), (3L, 30), (Long.MinValue, 40), (Long.MaxValue, 50))
val rows = Seq(
  probeRDD("rdd_overlap_extra_and_extremes", base,
    Seq((2L, 7), (3L, 9), (99L, 90), (Long.MinValue, -4))),
  probeRDD("rdd_empty", base, Seq.empty),
  probeRDD("rdd_no_overlap", base, Seq((90L, 1), (91L, 2))),
  probeRDD("rdd_duplicate_right_id", base, Seq((2L, 7), (2L, 8))),
  probeVertexRDD("vertex_rdd_partial", base, Seq((1L, 2), (Long.MaxValue, 5))),
  probeVertexRDD("vertex_rdd_empty", base, Seq.empty),
  probeRDD("empty_base", Seq.empty, Seq((1L, 4))))

val writer = new PrintWriter("/evidence/vertex-rdd-left-join-results.json")
writer.println(rows.mkString("[", ",\n", "]"))
writer.close()
System.exit(0)
