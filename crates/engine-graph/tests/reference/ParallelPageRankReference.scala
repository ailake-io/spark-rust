import org.apache.spark.graphx._
import org.apache.spark.graphx.lib.PageRank
import java.io.PrintWriter
{
  def number(value: Double): String = if (value.isNaN) "\"NaN\"" else if (value.isInfinity) "\""+value.toString+"\"" else value.toString
  val links = Seq((1L,2L),(1L,3L),(2L,3L),(3L,1L))
  val data = Seq(
    ("negative",Seq(-1L,2L),Seq((-1L,2L),(2L,-1L)),Array(2L,-1L)),
    ("asymmetric",Seq(1L,2L,3L,4L),links,Array(3L,1L,4L)),
    ("missing_source",Seq(1L,2L,3L,4L),links,Array(99L,1L)),
    ("duplicate_sources",Seq(1L,2L,3L,4L),links,Array(1L,2L,1L)),
    ("chain",Seq(1L,2L,3L),Seq((1L,2L),(2L,3L)),Array(1L,3L)),
    ("parallel",Seq(1L,2L,3L),Seq((1L,2L),(1L,2L),(2L,3L),(3L,1L)),Array(2L)),
    ("empty",Seq.empty[Long],Seq.empty[(Long,Long)],Array(99L)),
    ("self_loop",Seq(1L,2L,3L),Seq((1L,1L),(1L,2L),(2L,1L)),Array(2L,1L,99L)),
    ("isolated_only",Seq(5L),Seq.empty[(Long,Long)],Array(5L,99L,5L)))
  val results = scala.collection.mutable.ArrayBuffer.empty[String]
  for ((name,vertices,edges,sources) <- data) {
    val input = Graph(sc.parallelize(vertices.map(id => (id,1)),2),sc.parallelize(edges.map { case (src,dst) => Edge(src,dst,1) },2))
    for (iterations <- Seq(1,2,3,4,7); reset <- Seq(0.0,0.15,1.0)) {
      val output = PageRank.runParallelPersonalizedPageRank(input,iterations,reset,sources)
      val ranks = output.vertices.collect().sortBy(_._1).map { case (id,rank) => s"[$id,${rank.toArray.map(number).mkString("[",",","]")}]" }.mkString("[",",","]")
      val weights = output.edges.collect().sortBy(edge => (edge.srcId,edge.dstId)).map(edge => s"[${edge.srcId},${edge.dstId},${number(edge.attr)}]").mkString("[",",","]")
      val ids = vertices.mkString("[",",","]")
      val pairs = edges.map { case (src,dst) => s"[$src,$dst]" }.mkString("[",",","]")
      results += s"{\"graph\":\"$name\",\"sources\":${sources.mkString("[",",","]")},\"iterations\":$iterations,\"reset\":$reset,\"vertices\":$ids,\"edges\":$pairs,\"ranks\":$ranks,\"weights\":$weights}"
      output.unpersist(blocking=true)
    }
    input.unpersist(blocking=true)
  }
  val writer = new PrintWriter("/evidence/parallel-pagerank-results.json")
  writer.print(results.mkString("[",",","]"))
  writer.close()
  val input = Graph(sc.parallelize(Seq((1L,1)),2),sc.emptyRDD[Edge[Int]])
  val invalid = Seq(("empty_sources",1,0.15,Array.empty[Long]),("zero_iterations",0,0.15,Array(1L)),("nan_reset",1,Double.NaN,Array(1L)),("negative_reset",1,-0.1,Array(1L)))
  val errors = invalid.map { case (label,n,reset,sources) =>
    val result = try { PageRank.runParallelPersonalizedPageRank(input,n,reset,sources); "accepted" } catch { case e: Exception => e.getClass.getName }
    s"{\"case\":\"$label\",\"result\":\"$result\"}"
  }
  val validation = new PrintWriter("/evidence/parallel-pagerank-validation.json")
  validation.print(errors.mkString("[",",","]"))
  validation.close()
}
System.exit(0)
