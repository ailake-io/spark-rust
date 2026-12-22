import org.apache.spark.graphx._
import java.io.PrintWriter

{
  def q(s: String): String = "\"" + s.replace("\\", "\\\\").replace("\"", "\\\"") + "\""
  def sample(graph: Graph[String, Int], count: Int): Array[VertexId] =
    Array.fill(count)(graph.ops.pickRandomVertex())
  def frequencies(values: Array[VertexId]): String = {
    values.groupBy(identity).toSeq.sortBy(_._1)
      .map { case (id, rows) => s"[$id,${rows.length}]" }.mkString("[", ",", "]")
  }

  val small = Graph(
    sc.parallelize((0L until 5L).map(id => (id, s"small-$id")), 2),
    sc.parallelize(Seq.empty[Edge[Int]], 1), "default")
  val singleton = Graph(
    sc.parallelize(Seq((42L, "only")), 1),
    sc.parallelize(Seq.empty[Edge[Int]], 1), "default")
  val large = Graph(
    sc.parallelize((0L until 64L).map(id => (id, s"large-$id")), 2),
    sc.parallelize(Seq.empty[Edge[Int]], 1), "default")
  val smallSamples = sample(small, 128)
  val singleSamples = sample(singleton, 8)
  val largeSamples = sample(large, 32)
  val result = s"{\"small_vertex_ids\":[0,1,2,3,4]," +
    s"\"small_sample_count\":${smallSamples.length},\"small_counts\":${frequencies(smallSamples)}," +
    s"\"single_samples\":[${singleSamples.mkString(",")}]," +
    s"\"large_vertex_count\":64,\"large_sample_count\":${largeSamples.length}," +
    s"\"large_samples\":[${largeSamples.mkString(",")}] }"
  val out = new PrintWriter("/evidence/random-vertex-results.json")
  out.print(result)
  out.close()
}
System.exit(0)
