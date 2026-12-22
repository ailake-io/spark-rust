import java.io.PrintWriter

import org.apache.spark.graphx.util.GraphGenerators

def escape(value: String): String =
  value.replace("\\", "\\\\").replace("\"", "\\\"").replace("\n", "\\n")

def probe(label: String, src: Int, count: Int, maxVertexId: Int, seed: Long): String = {
  try {
    val edges = GraphGenerators.generateRandomEdges(src, count, maxVertexId, seed)
      .map(edge => s"[${edge.srcId},${edge.dstId},${edge.attr}]")
      .mkString("[", ",", "]")
    s"{\"case\":\"$label\",\"edges\":$edges}"
  } catch {
    case error: Throwable =>
      val message = Option(error.getMessage).getOrElse("")
      s"{\"case\":\"$label\",\"exceptionClass\":\"${error.getClass.getSimpleName}\",\"message\":\"${escape(message)}\"}"
  }
}

val rows = Seq(
  probe("seed_zero", 7, 8, 5, 0L),
  probe("seed_42_extreme_source", Int.MinValue, 6, 11, 42L),
  probe("negative_seed_single_target", -19, 5, 1, -99L),
  probe("zero_edges_zero_bound", 4, 0, 0, 42L),
  probe("negative_count", 4, -1, 5, 42L),
  probe("zero_bound", 4, 1, 0, 42L),
  probe("negative_bound", 4, 1, -1, 42L))

val writer = new PrintWriter("/evidence/random-edges-generator-results.json")
writer.println(rows.mkString("[", ",\n", "]"))
writer.close()
System.exit(0)
