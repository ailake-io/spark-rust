import org.apache.spark.graphx._
import org.apache.spark.graphx.lib.PageRank
import java.io.PrintWriter
{
  def number(value: Double): String = if (value.isNaN) "\"NaN\"" else if (value.isInfinity) "\""+value.toString+"\"" else value.toString
  val links = Seq((1L,2L),(1L,3L),(2L,3L),(3L,1L))
  val data = Seq(
    ("mutual_negative",Seq(-1L,2L),Seq((-1L,2L),(2L,-1L)),-1L),
    ("asymmetric",Seq(1L,2L,3L,4L),links,1L),
    ("isolated_source",Seq(1L,2L,3L,4L),links,4L),
    ("missing_source",Seq(1L,2L,3L,4L),links,99L),
    ("chain",Seq(1L,2L,3L),Seq((1L,2L),(2L,3L)),1L),
    ("parallel",Seq(1L,2L,3L),Seq((1L,2L),(1L,2L),(2L,3L),(3L,1L)),2L),
    ("empty",Seq.empty[Long],Seq.empty[(Long,Long)],99L))
  val results = scala.collection.mutable.ArrayBuffer.empty[String]
  for ((name,vertices,edges,source) <- data) {
    val input = Graph(sc.parallelize(vertices.map(id => (id,1)),2),sc.parallelize(edges.map { case (src,dst) => Edge(src,dst,1) },2))
    val base = Seq(("static",1,0.15,0.001),("static",3,0.15,0.001),("convergence",10000,0.15,0.001),
      ("static",3,0.0,0.001),("static",1,1.0,0.001),("convergence",10000,1.0,0.001),("convergence",10000,0.15,Double.PositiveInfinity))
    // At reset=0 cyclic personalized deltas need not converge; do not hang the oracle.
    val cases = if (Set("isolated_source","missing_source","chain","empty").contains(name)) base :+ (("convergence",10000,0.0,0.001)) else base
    for ((mode,iterations,reset,tolerance) <- cases) {
      val output = if (mode=="static") PageRank.runWithOptions(input,iterations,reset,Some(source)) else PageRank.runUntilConvergenceWithOptions(input,tolerance,reset,Some(source))
      val ranks = output.vertices.collect().sortBy(_._1).map { case (id,rank) => s"[$id,${number(rank)}]" }.mkString("[",",","]")
      val weights = output.edges.collect().sortBy(edge => (edge.srcId,edge.dstId)).map(edge => s"[${edge.srcId},${edge.dstId},${number(edge.attr)}]").mkString("[",",","]")
      val ids = vertices.mkString("[",",","]")
      val pairs = edges.map { case (src,dst) => s"[$src,$dst]" }.mkString("[",",","]")
      results += s"{\"graph\":\"$name\",\"mode\":\"$mode\",\"source\":$source,\"iterations\":$iterations,\"reset\":$reset,\"tolerance\":${number(tolerance)},\"vertices\":$ids,\"edges\":$pairs,\"ranks\":$ranks,\"weights\":$weights}"
      output.unpersist(blocking=true)
    }
    input.unpersist(blocking=true)
  }
  val writer = new PrintWriter("/evidence/personalized-pagerank-results.json")
  writer.print(results.mkString("[",",","]"))
  writer.close()
}
System.exit(0)
