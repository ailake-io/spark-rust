import org.apache.spark.graphx._
import java.io.PrintWriter

{
  def q(s: String): String = "\"" + s.replace("\\", "\\\\").replace("\"", "\\\"") + "\""
  def edgeRows(graph: Graph[String, String]): String =
    graph.edges.collect().sortBy(e => (e.srcId, e.dstId, e.attr))
      .map(e => s"[${e.srcId},${e.dstId},${q(e.attr)}]").mkString("[", ",", "]")
  def capturedError(run: => Unit): String = try {
    run
    "no error"
  } catch {
    case error: Throwable => error.getClass.getName + ":" +
      Option(error.getMessage).getOrElse("").replaceAll("\\s+", " ").take(400)
  }

  val graph = Graph[String, String](
    sc.parallelize(Seq((0L, "zero"), (1L, "one"), (2L, "two"),
      (3L, "three"), (4L, "four"), (9L, "isolated")), 2),
    sc.parallelize(Seq(
      Edge(0L, 1L, "a"), Edge(0L, 2L, "parallel"), Edge(0L, 2L, "parallel-second"),
      Edge(1L, 2L, "b"),
      Edge(1L, 0L, "back"), Edge(2L, 0L, "c"), Edge(2L, 2L, "self")), 2),
    "missing").partitionBy(PartitionStrategy.EdgePartition1D, 5)

  val edgeCalls = sc.longAccumulator("partition-map-edges-calls")
  val mappedEdges = graph.mapEdges[String]((pid: Int, iterator: Iterator[Edge[String]]) => {
    edgeCalls.add(1)
    val edges = iterator.map(edge => (edge.srcId, edge.dstId, edge.attr)).toVector
    edges.zipWithIndex.map { case ((_, _, attr), index) =>
      s"p$pid/i$index/n${edges.size}/$attr"
    }.iterator
  })
  val edgeOutput = edgeRows(mappedEdges)

  val tripletCalls = sc.longAccumulator("partition-map-triplets-calls")
  val mappedTriplets = graph.mapTriplets[String](
    (pid: Int, iterator: Iterator[EdgeTriplet[String, String]]) => {
      tripletCalls.add(1)
      val triplets = iterator.toVector
      triplets.zipWithIndex.map { case (t, index) =>
        s"p$pid/i$index/n${triplets.size}/${t.srcId}->${t.dstId}/" +
          s"${String.valueOf(t.srcAttr)}|${String.valueOf(t.dstAttr)}|${t.attr}"
      }.iterator
    },
    TripletFields.Src)
  val tripletOutput = edgeRows(mappedTriplets)

  val edgeLengthError = capturedError {
    graph.mapEdges[String]((pid: Int, iterator: Iterator[Edge[String]]) =>
      iterator.drop(1).map(_.attr)).edges.count()
    ()
  }
  val tripletLengthError = capturedError {
    graph.mapTriplets[String]((pid: Int, iterator: Iterator[EdgeTriplet[String, String]]) =>
      iterator.drop(1).map(_.attr), TripletFields.All).edges.count()
    ()
  }

  val result = s"{\"partition_count\":${graph.edges.partitions.length}," +
    s"\"edge_callback_count\":${edgeCalls.value},\"map_edges\":$edgeOutput," +
    s"\"triplet_callback_count\":${tripletCalls.value},\"map_triplets\":$tripletOutput," +
    s"\"map_edges_length_error\":${q(edgeLengthError)}," +
    s"\"map_triplets_length_error\":${q(tripletLengthError)}}"
  val out = new PrintWriter("/evidence/partition-iterator-results.json")
  out.print(result)
  out.close()
}
System.exit(0)
