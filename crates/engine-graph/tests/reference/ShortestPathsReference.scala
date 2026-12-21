import org.apache.spark.graphx._
import org.apache.spark.graphx.lib.ShortestPaths
import java.io.PrintWriter
{
  def number(value: Double): String = if (value.isNaN) "\"NaN\"" else if (value.isInfinity) "\""+value.toString+"\"" else value.toString
  val data = Seq(
    ("chain",Seq(1L,2L,3L,4L),Seq((1L,2L,9.5),(2L,3L,-2.0),(3L,4L,100.0))),
    ("asymmetric",Seq(1L,2L,3L,4L),Seq((1L,2L,5.0),(1L,3L,100.0),(2L,3L,0.0),(3L,1L,2.0))),
    ("self_loop_parallel",Seq(1L,2L,3L),Seq((1L,1L,Double.NaN),(1L,2L,Double.PositiveInfinity),(1L,2L,-1.0),(2L,3L,Double.NegativeInfinity))),
    ("extreme_ids",Seq(Long.MinValue,-1L,Long.MaxValue),Seq((Long.MinValue,-1L,1.0),(-1L,Long.MaxValue,-7.0))),
    ("isolated",Seq(5L,7L),Seq.empty[(Long,Long,Double)]),
    ("singleton",Seq(5L),Seq((5L,5L,-1.0))),
    ("empty",Seq.empty[Long],Seq.empty[(Long,Long,Double)]))
  val rows=scala.collection.mutable.ArrayBuffer.empty[String]
  for ((name,vertices,edges)<-data) {
    val input=Graph(sc.parallelize(vertices.map(id=>(id,1)),2),sc.parallelize(edges.map{case(s,d,w)=>Edge(s,d,w)},2))
    val first=vertices.headOption.getOrElse(99L)
    val last=vertices.lastOption.getOrElse(99L)
    for ((label,landmarks)<-Seq(("none",Seq.empty[Long]),("first",Seq(first)),("last",Seq(last)),("multiple_duplicates",vertices++Seq(99L,first,first)),("missing",Seq(99L)))) {
      val result=ShortestPaths.run(input,landmarks)
      val ranks=result.vertices.collect().sortBy(_._1).map{case(id,distances)=>s"[$id,${distances.toSeq.sortBy(_._1).map{case(target,d)=>s"[$target,$d]"}.mkString("[",",","]")}]"}.mkString("[",",","]")
      val links=result.edges.collect().sortBy(e=>(e.srcId,e.dstId,e.attr.toString)).map(e=>s"[${e.srcId},${e.dstId},${number(e.attr)}]").mkString("[",",","]")
      val original=edges.map{case(s,d,w)=>s"[$s,$d,${number(w)}]"}.mkString("[",",","]")
      rows+=s"{\"graph\":\"$name\",\"case\":\"$label\",\"vertices\":${vertices.mkString("[",",","]")},\"edges\":$original,\"landmarks\":${landmarks.mkString("[",",","]")},\"distances\":$ranks,\"result_edges\":$links}"
      result.unpersist(true)
    }
    input.unpersist(true)
  }
  val w=new PrintWriter("/evidence/shortest-paths-results.json");w.print(rows.mkString("[",",","]"));w.close()
}
System.exit(0)
