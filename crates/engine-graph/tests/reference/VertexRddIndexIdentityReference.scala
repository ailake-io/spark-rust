import java.io.PrintWriter

import org.apache.spark.graphx.{VertexRDD, VertexId}

def pairs(values: Seq[(VertexId, Int)]): String =
  values.sortBy(_._1).map { case (id, value) => s"[$id,$value]" }.mkString("[", ",", "]")

def capture(label: String)(body: => Seq[(VertexId, Int)]): String = {
  try s"{\"case\":\"$label\",\"vertices\":${pairs(body)}}"
  catch {
    case error: Throwable =>
      val message = Option(error.getMessage).getOrElse("").replace("\"", "\\\"")
      s"{\"case\":\"$label\",\"exceptionClass\":\"${error.getClass.getSimpleName}\",\"message\":\"$message\"}"
  }
}

val rows = Seq((1L, 10), (2L, 20), (3L, 30))
val base = VertexRDD(sc.parallelize(rows, 3))
val mapped = base.filter { case (id, _) => id != 2L }.mapValues((_, value) => value + 1)
val independent = VertexRDD(sc.parallelize(rows, 3))
val independentPartial = VertexRDD(sc.parallelize(rows.filter(_._1 != 2L), 3))
val independentTwoPartitions = VertexRDD(sc.parallelize(rows, 2))

val results = Seq(
  capture("left_zip_same_index") {
    base.leftZipJoin(mapped) { (_, left, right) => left + right.getOrElse(0) }.collect().toSeq
  },
  capture("inner_zip_same_index") {
    base.innerZipJoin(mapped) { (_, left, right) => left + right }.collect().toSeq
  },
  capture("left_zip_independent_index") {
    base.leftZipJoin(independent) { (_, left, right) => left + right.getOrElse(0) }.collect().toSeq
  },
  capture("inner_zip_independent_index") {
    base.innerZipJoin(independent) { (_, left, right) => left + right }.collect().toSeq
  },
  capture("left_zip_different_index_set") {
    base.leftZipJoin(independentPartial) { (_, left, right) => left + right.getOrElse(0) }.collect().toSeq
  },
  capture("inner_zip_different_index_set") {
    base.innerZipJoin(independentPartial) { (_, left, right) => left + right }.collect().toSeq
  },
  capture("left_zip_different_partition_count") {
    base.leftZipJoin(independentTwoPartitions) { (_, left, right) => left + right.getOrElse(0) }.collect().toSeq
  },
  capture("inner_zip_different_partition_count") {
    base.innerZipJoin(independentTwoPartitions) { (_, left, right) => left + right }.collect().toSeq
  })

val writer = new PrintWriter("/evidence/vertex-rdd-index-identity-results.json")
writer.println(results.mkString("[", ",\n", "]"))
writer.close()
System.exit(0)
