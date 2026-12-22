import org.apache.spark.graphx._
import org.apache.spark.graphx.util.GraphGenerators
import java.io.PrintWriter
{
 def string(value:Any):String="\""+value.toString.replace("\\","\\\\").replace("\"","\\\"")+"\""
 def graphJson(name:String,graph:Graph[_,_]):String={
  val vertices=graph.vertices.collect().sortBy(_._1).map{case(id,attr)=>s"[$id,${string(attr)}]"}.mkString("[",",","]")
  val edges=graph.edges.collect().sortBy(e=>(e.srcId,e.dstId)).map(e=>s"[${e.srcId},${e.dstId},${string(e.attr)}]").mkString("[",",","]")
  s"{\"name\":${string(name)},\"vertices\":$vertices,\"edges\":$edges}"
 }
 val rows=scala.collection.mutable.ArrayBuffer.empty[String]
 val errors=scala.collection.mutable.ArrayBuffer.empty[String]
 for((r,c)<-Seq((-1,3),(3,-1),(0,0),(0,3),(3,0),(1,1),(1,4),(4,1),(2,3),(3,2),(3,4))) {
  val name=s"grid_${r}_$c"
  try{rows+=graphJson(name,GraphGenerators.gridGraph(sc,r,c))}catch{case e:Exception=>errors+=s"{\"name\":${string(name)},\"error\":${string(e.getClass.getName)},\"message\":${string(Option(e.getMessage).getOrElse(""))}}"}
 }
 for(n<-Seq(-1,0,1,2,5)){
  val name=s"star_$n"
  try{rows+=graphJson(name,GraphGenerators.starGraph(sc,n))}catch{case e:Exception=>errors+=s"{\"name\":${string(name)},\"error\":${string(e.getClass.getName)},\"message\":${string(Option(e.getMessage).getOrElse(""))}}"}
 }
 val a=new PrintWriter("/evidence/graph-generators-results.json");a.print(rows.mkString("[",",","]"));a.close()
 val b=new PrintWriter("/evidence/graph-generators-errors.json");b.print(errors.mkString("[",",","]"));b.close()
}
System.exit(0)
