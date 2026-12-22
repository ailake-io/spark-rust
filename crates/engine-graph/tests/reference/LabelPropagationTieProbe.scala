import org.apache.spark.graphx._
import org.apache.spark.graphx.lib.LabelPropagation
import java.io.PrintWriter
{
 val labelSets=Seq(Seq(1L,2L,3L),Seq(-100L,7L,44L),Seq(Long.MinValue,0L,Long.MaxValue),Seq(8L,17L,26L,35L,44L),Seq(101L,1001L,10001L))
 val out=new PrintWriter("/evidence/tie-probe-results.txt")
 for((labels,index)<-labelSets.zipWithIndex;parts<-Seq(1,2,3);reverse<-Seq(false,true)){
  val center=999999L
  val ordered=if(reverse) labels.reverse else labels
  val vs=center+:ordered
  val es=ordered.map(id=>(center,id))
  val g=Graph(sc.parallelize(vs.map(id=>(id,1)),parts),sc.parallelize(es.map{case(s,d)=>Edge(s,d,1)},parts))
  val result=LabelPropagation.run(g,1).vertices.collect().toMap
  out.println(s"set=$index parts=$parts reverse=$reverse labels=${labels.mkString(",")} center=${result(center)} minimum=${labels.min}");out.flush()
  g.unpersist(true)
 }
 out.close()
}
System.exit(0)
