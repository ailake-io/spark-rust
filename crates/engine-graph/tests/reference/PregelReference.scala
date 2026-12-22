import org.apache.spark.graphx._
import java.io.PrintWriter

{
  def q(s: String): String = "\"" + s.replace("\\", "\\\\").replace("\"", "\\\"") + "\""
  def graphJson(name: String, graph: Graph[Int, Int]): String = {
    val vertices = graph.vertices.collect().sortBy(_._1)
      .map { case (id, attr) => s"[$id,$attr]" }.mkString("[", ",", "]")
    val edges = graph.edges.collect().sortBy(e => (e.srcId, e.dstId, e.attr))
      .map(e => s"[${e.srcId},${e.dstId},${e.attr}]").mkString("[", ",", "]")
    s"{\"name\":${q(name)},\"vertices\":$vertices,\"edges\":$edges}"
  }

  val graph = Graph[Int, Int](
    sc.parallelize(Seq((-2L, 0), (0L, 0), (1L, 0), (2L, 0), (3L, 0), (9L, 0)), 2),
    sc.parallelize(Seq(
      Edge(-2L, 0L, 10), Edge(0L, 1L, 11), Edge(1L, 2L, 12),
      Edge(2L, 0L, 13), Edge(2L, 3L, 14), Edge(3L, 1L, 15),
      Edge(0L, 1L, 16), Edge(3L, 3L, 17)), 2), 0)

  val rows = for {
    (name, direction) <- Seq(
      "Out" -> EdgeDirection.Out,
      "In" -> EdgeDirection.In,
      "Either" -> EdgeDirection.Either,
      "Both" -> EdgeDirection.Both)
    maxIterations <- Seq(1, 2, 5)
  } yield {
    val result = graph.pregel(1, maxIterations, direction)(
      (id, attr, message) => attr + message,
      triplet => Iterator((triplet.dstId, 1)),
      (left, right) => left + right)
    s"{\"direction\":${q(name)},\"max_iterations\":$maxIterations,${graphJson("graph", result).drop(1)}"
  }

  val quiet = graph.pregel(7, 5, EdgeDirection.Either)(
    (id, attr, message) => attr + message,
    _ => Iterator.empty[(VertexId, Int)],
    (left, right) => left + right)
  val empty = Graph[Int, Int](
    sc.parallelize(Seq.empty[(VertexId, Int)], 1),
    sc.parallelize(Seq.empty[Edge[Int]], 1), 0)
  val emptyResult = empty.pregel(7, 5, EdgeDirection.Either)(
    (id, attr, message) => attr + message,
    triplet => Iterator((triplet.dstId, 1)),
    (left, right) => left + right)
  def iterationError(limit: Int): String = {
    try {
      graph.pregel(1, limit, EdgeDirection.Out)(
        (id, attr, message) => attr + message,
        triplet => Iterator((triplet.dstId, 1)),
        (left, right) => left + right)
      "no error"
    } catch {
      case error: Throwable => error.getClass.getName + ":" + error.getMessage
    }
  }
  val zeroError = iterationError(0)
  val negativeError = iterationError(-1)

  val result = s"{\"directions\":${rows.mkString("[", ",", "]")}," +
    s"\"quiet\":${graphJson("quiet", quiet)},\"empty\":${graphJson("empty", emptyResult)}," +
    s"\"zero_error\":${q(zeroError)},\"negative_error\":${q(negativeError)}}"
  val out = new PrintWriter("/evidence/pregel-results.json")
  out.print(result)
  out.close()
}
System.exit(0)
