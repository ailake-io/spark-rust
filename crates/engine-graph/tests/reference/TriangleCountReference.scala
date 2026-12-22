import org.apache.spark.graphx._
import org.apache.spark.graphx.lib.TriangleCount
import java.io.PrintWriter
{
  val data = Seq(
    ("forward_triangle",Seq(1L,2L,3L,4L),Seq((1L,2L,1),(2L,3L,1),(1L,3L,1))),
    ("reverse_triangle",Seq(1L,2L,3L,4L),Seq((2L,1L,1),(3L,2L,1),(3L,1L,1))),
    ("bidirectional_triangle",Seq(1L,2L,3L,4L),Seq((1L,2L,1),(2L,1L,2),(2L,3L,3),(3L,2L,4),(1L,3L,5),(3L,1L,6))),
    ("bidirectional_square_diagonal",Seq(1L,2L,3L,4L),Seq((1L,2L,1),(2L,1L,1),(2L,3L,1),(3L,2L,1),(3L,4L,1),(4L,3L,1),(1L,4L,1),(4L,1L,1),(1L,3L,1),(3L,1L,1))),
    ("one_way_edges",Seq(1L,2L,3L,4L),Seq((1L,2L,1),(2L,3L,1),(3L,1L,1),(3L,4L,1))),
    ("parallel_edges",Seq(1L,2L,3L),Seq((1L,2L,1),(1L,2L,2),(2L,1L,3),(2L,3L,4),(3L,2L,5),(1L,3L,6),(3L,1L,7))),
    ("self_loops",Seq(1L,2L,3L),Seq((1L,1L,1),(1L,2L,1),(2L,1L,1),(2L,3L,1),(3L,2L,1),(1L,3L,1),(3L,1L,1))),
    ("disconnected",Seq(-2L,-1L,5L,6L,9L),Seq((-2L,-1L,1),(-1L,-2L,1),(5L,6L,1),(6L,5L,1))),
    ("empty_edges",Seq(-2L,0L,5L),Seq.empty[(Long,Long,Int)]),
    ("empty_graph",Seq.empty[Long],Seq.empty[(Long,Long,Int)]),
    ("duplicate_orientations",Seq(1L,2L,3L),Seq((1L,2L,1),(2L,1L,2),(1L,2L,3),(2L,3L,4),(3L,2L,5),(1L,3L,6),(3L,1L,7))))
  val rows=scala.collection.mutable.ArrayBuffer.empty[String]
  for ((name,vertices,edges)<-data) {
    val input=Graph(sc.parallelize(vertices.map(id=>(id,1)),2),sc.parallelize(edges.map{case(s,d,w)=>Edge(s,d,w)},2))
    val result=TriangleCount.run(input)
    val counts=result.vertices.collect().sortBy(_._1).map{case(id,count)=>s"[$id,$count]"}.mkString("[",",","]")
    val outputEdges=result.edges.collect().map(e=>(e.srcId,e.dstId,e.attr)).sortBy(identity).map{case(s,d,w)=>s"[$s,$d,$w]"}.mkString("[",",","]")
    val inputEdges=edges.map{case(s,d,w)=>s"[$s,$d,$w]"}.mkString("[",",","]")
    rows+=s"{\"graph\":\"$name\",\"vertices\":${vertices.mkString("[",",","]")},\"edges\":$inputEdges,\"counts\":$counts,\"result_edges\":$outputEdges}"
    result.unpersist(true);input.unpersist(true)
  }
  val writer=new PrintWriter("/evidence/triangle-count-results.json");writer.print(rows.mkString("[",",","]"));writer.close()
}
System.exit(0)
