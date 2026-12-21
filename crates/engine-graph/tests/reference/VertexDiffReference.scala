import org.apache.spark.graphx._
import java.io.PrintWriter
{
  val left = VertexRDD(sc.parallelize(Seq((1L,10),(2L,20),(3L,30)),2))
  val right = VertexRDD(sc.parallelize(Seq((1L,10),(2L,99),(4L,40)),3))
  val empty = VertexRDD(sc.parallelize(Seq.empty[(Long,Int)],2))
  val cases = Seq("forward" -> left.diff(right), "reverse" -> right.diff(left),
    "same" -> left.diff(left), "empty_left" -> empty.diff(right), "empty_right" -> left.diff(empty))
  def rows(rdd: VertexRDD[Int]): String = rdd.collect().sortBy(_._1).map { case (id,value) => s"[$id,$value]" }.mkString("[",",","]")
  val counter = sc.longAccumulator("vertex-diff-left-evaluations")
  val cached = left.mapValues((id: VertexId, value: Int) => {counter.add(1); value}).cache()
  val before = counter.value
  cached.count()
  val afterCached = counter.value
  val result = cached.diff(right)
  val afterPlan = counter.value
  val cachedRows = rows(result)
  val afterDiff = counter.value
  cached.unpersist(blocking = true)
  val recomputedRows = rows(result)
  val afterUnpersist = counter.value
  val writer = new PrintWriter("/evidence/vertex-diff-results.json")
  writer.print(cases.map { case (name,rdd) => "\"" + name + "\":" + rows(rdd) }.mkString("{",",",","))
  writer.print(s"\"partition_counts\":[${left.partitioner.get.numPartitions},${right.partitioner.get.numPartitions},${left.diff(right).partitioner.get.numPartitions}],")
  writer.print(s"\"cache_evaluations\":[$before,$afterCached,$afterPlan,$afterDiff,$afterUnpersist],\"cached_rows\":$cachedRows,\"recomputed_rows\":$recomputedRows}")
  writer.close()
}
System.exit(0)
