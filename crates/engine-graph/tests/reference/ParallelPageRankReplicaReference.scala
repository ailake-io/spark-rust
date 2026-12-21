import org.apache.spark.graphx._
import breeze.linalg.{SparseVector,Vector}
import java.io.PrintWriter
{
 val w=new PrintWriter("/evidence/trace-results.txt")
 val input=Graph(sc.parallelize(Seq(1L,2L,3L,4L).map(id=>(id,1)),2),sc.parallelize(Seq((1L,2L),(1L,3L),(2L,3L),(3L,1L)).map{case(s,d)=>Edge(s,d,1)},2))
 val zero:Vector[Double]=SparseVector.zeros[Double](3)
 val sources=Map(3L->(SparseVector[Double](3)((0,1.0)):Vector[Double]),1L->(SparseVector[Double](3)((1,1.0)):Vector[Double]),4L->(SparseVector[Double](3)((2,1.0)):Vector[Double]))
 val bc=sc.broadcast(sources)
 var g=input.outerJoinVertices(input.outDegrees)((id,old,deg)=>deg.getOrElse(0)).mapTriplets(e=>1.0/e.srcAttr).mapVertices((id,degree)=>bc.value.getOrElse(id,zero))
 for(n<-1 to 3){
  w.println("TRIPLETS "+n+" "+g.triplets.collect().map(e=>s"${e.srcId}->${e.dstId}:${e.srcAttr}").mkString(" "))
  val msgs=g.aggregateMessages[Vector[Double]](ctx=>ctx.sendToDst(ctx.srcAttr *:* ctx.attr),(a,b)=>a +:+ b,TripletFields.Src)
  w.println("MSGS "+n+" "+msgs.collect().sortBy(_._1).mkString(" "))
  val old=g
  g=g.outerJoinVertices(msgs)((id,rank,msg)=>(msg.getOrElse(zero) *:* .85) +:+ (bc.value.getOrElse(id,zero) *:* .15)).cache()
  g.edges.foreachPartition(_=>())
  w.println("VERTICES "+n+" "+g.vertices.collect().sortBy(_._1).mkString(" "));w.flush()
  old.vertices.unpersist();old.edges.unpersist()
 }
 w.close()
}
System.exit(0)
