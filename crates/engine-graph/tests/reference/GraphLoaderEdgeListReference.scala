import java.io.PrintWriter
import java.nio.charset.StandardCharsets
import java.nio.file.Files

import scala.jdk.CollectionConverters._

import org.apache.spark.graphx.GraphLoader
import org.apache.spark.storage.StorageLevel

def escape(value: String): String =
  value.replace("\\", "\\\\").replace("\"", "\\\"").replace("\n", "\\n")

def probe(label: String, lines: Seq[String], canonical: Boolean): String = {
  val input = new java.io.File(s"/evidence/$label.txt")
  Files.write(input.toPath, lines.asJava, StandardCharsets.UTF_8)
  val encodedLines = lines.map(line => s"\"${escape(line)}\"").mkString("[", ",", "]")
  try {
    val graph = GraphLoader.edgeListFile(sc, input.getAbsolutePath, canonicalOrientation = canonical)
    val vertices = graph.vertices.collect().sortBy(_._1)
      .map { case (id, attr) => s"[$id,$attr]" }.mkString("[", ",", "]")
    val edges = graph.edges.collect().sortBy(edge => (edge.srcId, edge.dstId, edge.attr))
      .map(edge => s"[${edge.srcId},${edge.dstId},${edge.attr}]").mkString("[", ",", "]")
    val verticesCached = graph.vertices.getStorageLevel != StorageLevel.NONE
    val edgesCached = graph.edges.getStorageLevel != StorageLevel.NONE
    s"{\"case\":\"$label\",\"lines\":$encodedLines,\"canonicalOrientation\":$canonical,\"verticesCached\":$verticesCached,\"edgesCached\":$edgesCached,\"vertices\":$vertices,\"edges\":$edges}"
  } catch {
    case error: Throwable =>
      var cause = error
      while (cause.getCause != null) cause = cause.getCause
      val message = Option(cause.getMessage).getOrElse("")
      s"{\"case\":\"$label\",\"lines\":$encodedLines,\"canonicalOrientation\":$canonical,\"exceptionClass\":\"${cause.getClass.getSimpleName}\",\"message\":\"${escape(message)}\"}"
  }
}

val rows = Seq(
  probe("comments_blank_extra_and_parallel", Seq(
    "# comment", "10 -5", "10 2 trailing field", "10 2 duplicate", "2 10", "99 99", "", "-9223372036854775808 9223372036854775807"), false),
  probe("canonical_orientation", Seq("10 -5", "2 10", "99 99", "-3 -9"), true),
  probe("empty_file", Seq.empty, false),
  probe("single_id", Seq("42"), false),
  probe("invalid_id", Seq("abc 2"), false),
  probe("leading_whitespace", Seq(" 1 2"), false),
  probe("whitespace_only", Seq("   "), false))

val writer = new PrintWriter("/evidence/graph-loader-edge-list-results.json")
writer.println(rows.mkString("[", ",\n", "]"))
writer.close()
System.exit(0)
