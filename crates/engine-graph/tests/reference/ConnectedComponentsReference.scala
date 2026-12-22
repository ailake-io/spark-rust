import org.apache.spark.graphx._
import org.apache.spark.graphx.lib.ConnectedComponents
import java.io.PrintWriter
{
  val data=Seq(
    ("one_way_chain",Seq(1L,2L,3L,4L,10L),Seq((1L,2L),(2L,3L),(3L,4L))),
    ("reverse_edges",Seq(1L,2L,3L,4L),Seq((4L,3L),(3L,2L),(2L,1L))),
    ("weak_directed_cycle",Seq(-8L,-2L,4L,9L,99L),Seq((-8L,4L),(9L,4L),(9L,-2L))),
    ("parallel_self",Seq(1L,2L,3L),Seq((1L,1L),(1L,2L),(1L,2L),(3L,3L))),
    ("extreme_ids",Seq(Long.MinValue,-1L,0L,Long.MaxValue),Seq((Long.MinValue,-1L),(Long.MaxValue,0L))),
    ("isolated",Seq(-5L,0L,11L),Seq.empty[(Long,Long)]),
    ("empty",Seq.empty[Long],Seq.empty[(Long,Long)]))
  val rows=scala.collection.mutable.ArrayBuffer.empty[String]
  for((name,vertices,edges)<-data){
    val graph=Graph(sc.parallelize(vertices.map(id=>(id,7)),2),sc.parallelize(edges.map{case(s,d)=>Edge(s,d,s.toString+"/"+d)},2))
    for(limit<-Seq(1,2,10)){
      val out=ConnectedComponents.run(graph,limit)
      val labels=out.vertices.collect().sortBy(_._1).map{case(id,label)=>s"[$id,$label]"}.mkString("[",",","]")
      val outputEdges=out.edges.collect().map(e=>s"[${e.srcId},${e.dstId},\"${e.attr}\"]").mkString("[",",","]")
      rows+=s"{\"graph\":\"$name\",\"limit\":$limit,\"vertices\":${vertices.mkString("[",",","]")},\"edges\":${edges.map{case(s,d)=>s"[$s,$d]"}.mkString("[",",","]")},\"labels\":$labels,\"result_edges\":$outputEdges}"
      out.unpersist(true)
    }
    graph.unpersist(true)
  }
  val bad=try{val g=Graph(sc.parallelize(Seq((1L,1)),1),sc.emptyRDD[Edge[Int]]);ConnectedComponents.run(g,0);"accepted"}catch{case e:Exception=>e.getClass.getName}
  val w=new PrintWriter("/evidence/connected-components-results.json");w.print(rows.mkString("[",",","]"));w.close()
  val e=new PrintWriter("/evidence/connected-components-zero-limit.txt");e.print(bad);e.close()
}
System.exit(0)
