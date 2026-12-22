import org.apache.spark.graphx._
import org.apache.spark.graphx.util.GraphGenerators
import java.io.PrintWriter

{
  val cases = Seq((1, 0), (2, 0), (2, 1), (3, 0), (3, 4), (5, 1), (5, 8), (8, 8))
  val rows = cases.map { case (requested, count) =>
    val padded = math.round(math.pow(2.0, math.ceil(math.log(requested) / math.log(2.0)))).toInt
    val graph = GraphGenerators.rmatGraph(sc, requested, count)
    val vertices = graph.vertices.collect().sortBy(_._1)
      .map { case (id, degree) => s"[$id,$degree]" }.mkString("[", ",", "]")
    val edges = graph.edges.collect().sortBy(e => (e.srcId, e.dstId))
      .map(e => s"[${e.srcId},${e.dstId},${e.attr}]").mkString("[", ",", "]")
    s"{\"requested\":$requested,\"numEdges\":$count,\"padded\":$padded,\"vertices\":$vertices,\"edges\":$edges}"
  }
  val out = new PrintWriter("/evidence/rmat-results.json")
  out.print(rows.mkString("[", ",", "]"))
  out.close()
}
System.exit(0)
