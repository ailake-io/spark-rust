import org.apache.spark.graphx._
import org.apache.spark.graphx.util.GraphGenerators
import java.io.PrintWriter

{
  val cases = Seq(
    (-1, 1.0, 0.5, 42L, 1),
    (0, 1.0, 0.5, 42L, 1),
    (1, -1.0, 0.0, 42L, 1),
    (5, 0.0, 0.0, 42L, 1),
    (7, 1.0, 0.5, 0L, 1),
    (10, 2.0, 0.5, 1234L, 1),
    (20, 4.0, 1.3, 0L, 1),
    (8, 0.5, -0.7, 98765L, 1),
    (5, 0.0, 0.0, -42L, 1),
    (6, 0.8, 0.4, 777L, 1),
    (6, 0.8, 0.4, 777L, 3))
  val rows = cases.map { case (n, mu, sigma, seed, parts) =>
    val graph = GraphGenerators.logNormalGraph(sc, n, parts, mu, sigma, seed)
    val vertices = graph.vertices.collect().sortBy(_._1)
      .map { case (id, degree) => s"[$id,$degree]" }.mkString("[", ",", "]")
    val edges = graph.edges.collect().sortBy(e => (e.srcId, e.dstId))
      .map(e => s"[${e.srcId},${e.dstId},${e.attr}]").mkString("[", ",", "]")
    s"{\"n\":$n,\"mu\":$mu,\"sigma\":$sigma,\"seed\":$seed,\"parts\":$parts,\"vertices\":$vertices,\"edges\":$edges}"
  }
  val out = new PrintWriter("/evidence/lognormal-results.json")
  out.print(rows.mkString("[", ",", "]"))
  out.close()
}
System.exit(0)
