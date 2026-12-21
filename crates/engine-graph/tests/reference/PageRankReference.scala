import org.apache.spark.graphx._
import org.apache.spark.graphx.lib.PageRank
import java.io.PrintWriter
{
  def number(value: Double): String = if (value.isNaN) "\"NaN\"" else if (value.isInfinity) "\""+value.toString+"\"" else value.toString
  val asymmetric = sys.env.get("PAGERANK_ASYMMETRIC").contains("1")
  val boundaries = sys.env.get("PAGERANK_BOUNDARIES").contains("1")
  val baseData = Seq(
    ("mutual",Seq(1L,2L),Seq((1L,2L),(2L,1L))),
    ("chain",Seq(1L,2L,3L),Seq((1L,2L),(2L,3L))),
    ("sink_isolated",Seq(1L,2L,3L,4L),Seq((1L,2L),(1L,3L))),
    ("parallel",Seq(1L,2L,3L),Seq((1L,2L),(1L,2L),(2L,3L),(3L,1L))),
    ("selfloop",Seq(1L,2L),Seq((1L,1L))))
  val data = if (asymmetric) Seq(("asymmetric",Seq(1L,2L,3L),Seq((1L,2L),(1L,3L),(2L,3L),(3L,1L)))) else if (boundaries) baseData :+ ("empty",Seq.empty[Long],Seq.empty[(Long,Long)]) else baseData
  val results = scala.collection.mutable.ArrayBuffer.empty[String]
  for ((name,vertices,edges) <- data) {
    val input = Graph(sc.parallelize(vertices.map(id => (id,1)),2),sc.parallelize(edges.map { case (src,dst) => Edge(src,dst,1) },2))
    val cases = if (asymmetric) Seq(("static",1,0.15,0.001),("static",3,0.15,0.001),("convergence",10000,0.15,0.1),("convergence",10000,0.15,0.01),("convergence",10000,0.15,0.001)) else if (boundaries) Seq(("static",3,0.0,0.001),("convergence",10000,0.0,0.001),("convergence",10000,1.0,0.001),("static",1,0.0,0.001),("convergence",10000,0.15,Double.PositiveInfinity)) else Seq(("static",1,0.15,0.001),("static",3,0.15,0.001),("convergence",10000,0.15,0.001),("static",1,1.0,0.001))
    for ((mode,iterations,reset,tolerance) <- cases) {
      val output = if (mode=="static") PageRank.run(input,iterations,reset) else PageRank.runUntilConvergence(input,tolerance,reset)
      val ranks = output.vertices.collect().sortBy(_._1).map { case (id,rank) => s"[$id,${number(rank)}]" }.mkString("[",",","]")
      val weights = output.edges.collect().sortBy(edge => (edge.srcId,edge.dstId)).map(edge => s"[${edge.srcId},${edge.dstId},${number(edge.attr)}]").mkString("[",",","]")
      val ids = vertices.mkString("[",",","]")
      val links = edges.map { case (src,dst) => s"[$src,$dst]" }.mkString("[",",","]")
      results += s"{\"graph\":\"$name\",\"mode\":\"$mode\",\"iterations\":$iterations,\"reset\":$reset,\"tolerance\":${number(tolerance)},\"vertices\":$ids,\"edges\":$links,\"ranks\":$ranks,\"weights\":$weights}"
      output.unpersist(blocking = true)
    }
    input.unpersist(blocking = true)
  }
  val writer = new PrintWriter(if (asymmetric) "/evidence/pagerank-asymmetric-results.json" else if (boundaries) "/evidence/pagerank-boundary-results.json" else "/evidence/pagerank-results.json")
  writer.print(results.mkString("[",",","]"))
  writer.close()
}
System.exit(0)
