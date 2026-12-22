import java.io.PrintWriter

import org.apache.spark.graphx.{VertexRDD, VertexId}

def pairs(values: Seq[(VertexId, Int)]): String =
  values.sortBy(_._1).map { case (id, value) => s"[$id,$value]" }.mkString("[", ",", "]")

def probe(label: String, rows: Seq[(VertexId, Int)], visible: Set[VertexId], partitions: Int = 3): String = {
  try {
    val base = VertexRDD(sc.parallelize(rows, partitions))
    val filtered = base.filter { case (id, _) => visible.contains(id) }
    val result = filtered.reindex()
    s"{\"case\":\"$label\",\"base\":${pairs(rows)},\"visible\":${pairs(result.collect().toSeq)},\"partitions\":${result.partitions.length},\"hashPartitions\":${result.partitioner.map(_.numPartitions).getOrElse(-1)}}"
  } catch {
    case error: Throwable =>
      val message = Option(error.getMessage).getOrElse("").replace("\"", "\\\"")
      s"{\"case\":\"$label\",\"exceptionClass\":\"${error.getClass.getSimpleName}\",\"message\":\"$message\"}"
  }
}

val baseRows = Seq((1L, 10), (2L, 20), (3L, 30), (Long.MinValue, 40), (Long.MaxValue, 50))
val rows = Seq(
  probe("filtered_vertices", baseRows, Set(1L, 3L, Long.MaxValue)),
  probe("all_vertices", baseRows, baseRows.map(_._1).toSet),
  probe("empty_visible", baseRows, Set.empty),
  probe("empty_base", Seq.empty, Set(1L), partitions = 2))

val base = VertexRDD(sc.parallelize(baseRows, 3))
val indexResults = try {
  val filteredReindexed = base.filter { case (id, _) => id != 2L }.reindex()
  val sameNewIndex = filteredReindexed.leftZipJoin(
    filteredReindexed.mapValues((_, value) => value + 1)) {
    (_, value, other) => value + other.getOrElse(0)
  }.collect().toSeq
  val mismatch = try {
    base.leftZipJoin(filteredReindexed)((_, left, right) => left + right.getOrElse(0)).collect()
    "none"
  } catch {
    case error: Throwable => error.getClass.getSimpleName
  }
  s"{\"case\":\"index_identity\",\"same_reindexed_index\":${pairs(sameNewIndex)},\"original_vs_reindexed_error\":\"$mismatch\"}"
} catch {
  case error: Throwable =>
    s"{\"case\":\"index_identity\",\"exceptionClass\":\"${error.getClass.getSimpleName}\",\"message\":\"${Option(error.getMessage).getOrElse("").replace("\"", "\\\"")}\"}"
}

val writer = new PrintWriter("/evidence/vertex-rdd-reindex-results.json")
writer.println(rows.mkString("[", ",\n", "]").dropRight(1) + ",\n" + indexResults + "]")
writer.close()
System.exit(0)
