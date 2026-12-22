import org.apache.spark.graphx._
import org.apache.spark.graphx.lib.LabelPropagation
import java.io.PrintWriter
{
 val data=Seq(
  ("pair",Seq(1L,2L),Seq((1L,2L))),
  ("star",Seq(0L,1L,2L,3L),Seq((0L,1L),(0L,2L),(0L,3L))),
  ("path4",Seq(0L,1L,2L,3L),Seq((0L,1L),(1L,2L),(2L,3L))),
  ("directed_cycle",Seq(-3L,1L,5L,9L),Seq((-3L,1L),(1L,5L),(5L,9L),(9L,-3L))),
  ("parallel_self",Seq(1L,2L,4L),Seq((1L,1L),(1L,2L),(1L,2L),(2L,4L))),
  ("disconnected",Seq(-9L,-2L,1L,3L,10L),Seq((-9L,-2L),(1L,3L),(3L,10L))),
  ("empty_edges",Seq(-1L,0L,5L),Seq.empty[(Long,Long)]),
  ("empty_graph",Seq.empty[Long],Seq.empty[(Long,Long)]),
  ("complete3",Seq(1L,2L,3L),Seq((1L,2L),(2L,1L),(1L,3L),(3L,1L),(2L,3L),(3L,2L))))
 val rows=scala.collection.mutable.ArrayBuffer.empty[String]
 for((name,vertices,edges)<-data){
  val g=Graph(sc.parallelize(vertices.map(id=>(id,1)),2),sc.parallelize(edges.map{case(s,d)=>Edge(s,d,"edge")},2))
  for(steps<-Seq(1,2,3,5,10)){
   val out=LabelPropagation.run(g,steps)
   val labels=out.vertices.collect().sortBy(_._1).map{case(id,label)=>s"[$id,$label]"}.mkString("[",",","]")
   val outEdges=out.edges.collect().map(e=>s"[${e.srcId},${e.dstId},\"${e.attr}\"]").mkString("[",",","]")
   rows+=s"{\"graph\":\"$name\",\"steps\":$steps,\"vertices\":${vertices.mkString("[",",","]")},\"edges\":${edges.map{case(s,d)=>s"[$s,$d]"}.mkString("[",",","]")},\"labels\":$labels,\"result_edges\":$outEdges}"
   out.unpersist(true)
  }
  g.unpersist(true)
 }
 val zero=try{val g=Graph(sc.parallelize(Seq((1L,1)),1),sc.emptyRDD[Edge[Int]]);LabelPropagation.run(g,0);"accepted"}catch{case e:Exception=>e.getClass.getName}
 val w=new PrintWriter("/evidence/label-propagation-results.json");w.print(rows.mkString("[",",","]"));w.close()
 val e=new PrintWriter("/evidence/zero-steps.txt");e.print(zero);e.close()
}
System.exit(0)
