import java.io.PrintWriter

import org.apache.spark.graphx._
import org.apache.spark.graphx.lib.PageRank

val inputVertices = Seq((1L, 0), (2L, 0), (3L, 0), (4L, 0))
val inputEdges = Seq(
  Edge(1L, 2L, 0), Edge(1L, 3L, 0), Edge(2L, 3L, 0),
  Edge(3L, 1L, 0), Edge(3L, 4L, 0))
val input: Graph[Int, Int] = Graph(sc.parallelize(inputVertices), sc.parallelize(inputEdges), 0)

def num(value: Double): String = {
  if (value.isNaN) "\"NaN\""
  else if (value == Double.PositiveInfinity) "\"Infinity\""
  else if (value == Double.NegativeInfinity) "\"-Infinity\""
  else java.lang.Double.toString(value)
}

def graphJson(label: String, graph: Graph[Double, Double]): String = {
  val vertices = graph.vertices.collect().sortBy(_._1)
    .map { case (id, rank) => s"[$id,${num(rank)}]" }.mkString("[", ",", "]")
  val edges = graph.edges.collect().sortBy(e => (e.srcId, e.dstId, e.attr))
    .map(edge => s"[${edge.srcId},${edge.dstId},${num(edge.attr)}]")
    .mkString("[", ",", "]")
  s"{\"case\":\"$label\",\"vertices\":$vertices,\"edges\":$edges}"
}

val firstPass = PageRank.run(input, 2, 0.2)
val resumed = new GraphOps[Int, Int](input).staticPageRank(3, 0.2, firstPass)

val alternatePrevious: Graph[Double, Double] = Graph(
  sc.parallelize(Seq((10L, 0.1), (20L, 0.2), (30L, 0.3), (40L, 0.4))),
  sc.parallelize(Seq(Edge(10L, 20L, 0.5), Edge(20L, 30L, 0.25),
      Edge(30L, 10L, 0.75), Edge(40L, 10L, 0.5))),
  0.0)
val alternateOutput = new GraphOps[Int, Int](input).staticPageRank(2, 0.15, alternatePrevious)

val emptyInput: Graph[Int, Int] = Graph(
  sc.parallelize(Seq.empty[(Long, Int)]), sc.parallelize(Seq.empty[Edge[Int]]), 0)
val emptyPrevious: Graph[Double, Double] =
  Graph(sc.parallelize(Seq.empty[(Long, Double)]),
    sc.parallelize(Seq.empty[Edge[Double]]), 0.0)
val emptyOutput = new GraphOps[Int, Int](emptyInput).staticPageRank(2, 0.15, emptyPrevious)

val shortPrevious: Graph[Double, Double] = Graph(
  sc.parallelize(Seq((99L, 0.1), (100L, 0.2))),
  sc.parallelize(Seq(Edge(99L, 100L, 0.5))), 0.0)
val mismatch = try {
  new GraphOps[Int, Int](input).staticPageRank(1, 0.15, shortPrevious)
  "{\"case\":\"vertex_count_mismatch\",\"accepted\":true}"
} catch {
  case error: IllegalArgumentException =>
    val message = error.getMessage.replace("\\", "\\\\").replace("\"", "\\\"")
    s"{\"case\":\"vertex_count_mismatch\",\"exceptionClass\":\"${error.getClass.getSimpleName}\",\"message\":\"$message\"}"
}

val rows = Seq(
  graphJson("resume_previous_result", resumed),
  graphJson("uses_previous_graph_topology", alternateOutput),
  graphJson("empty", emptyOutput),
  mismatch)
val writer = new PrintWriter("/evidence/previous-pagerank-results.json")
writer.println(rows.mkString("[", ",\n", "]"))
writer.close()
System.exit(0)
