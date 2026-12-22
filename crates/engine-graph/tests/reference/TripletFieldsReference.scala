import org.apache.spark.graphx._
import java.io.PrintWriter

{
  def q(s: String): String = "\"" + s.replace("\\", "\\\\").replace("\"", "\\\"") + "\""
  val graph = Graph[String, String](
    sc.parallelize(Seq(
      (1L, "one"), (2L, "two"), (3L, "three"), (4L, "four"), (9L, "isolated")), 2),
    sc.parallelize(Seq(
      Edge(1L, 2L, "a"), Edge(1L, 2L, "parallel"), Edge(2L, 1L, "back"),
      Edge(2L, 2L, "self"), Edge(3L, 4L, "chain")), 2), "missing")

  val fieldRows = Seq(
    ("None", TripletFields.None),
    ("EdgeOnly", TripletFields.EdgeOnly),
    ("Src", TripletFields.Src),
    ("Dst", TripletFields.Dst),
    ("SrcDst", new TripletFields(true, true, false)),
    ("SrcEdge", new TripletFields(true, false, true)),
    ("DstEdge", new TripletFields(false, true, true)),
    ("All", TripletFields.All))

  def edgeText(src: Any, dst: Any, edge: Any): String =
    s"${String.valueOf(src)}|${String.valueOf(dst)}|${String.valueOf(edge)}"

  val mapped = fieldRows.map { case (name, fields) =>
    val result = graph.mapTriplets[String](
      (t: EdgeTriplet[String, String]) => edgeText(t.srcAttr, t.dstAttr, t.attr), fields)
    val edges = result.edges.collect().sortBy(e => (e.srcId, e.dstId, e.attr))
      .map(e => s"[${e.srcId},${e.dstId},${q(e.attr)}]").mkString("[", ",", "]")
    s"{\"fields\":${q(name)},\"edges\":$edges}"
  }

  val aggregated = fieldRows.map { case (name, fields) =>
    val messages = graph.aggregateMessages[Vector[String]](
      ctx => {
        val message = Vector(edgeText(ctx.srcAttr, ctx.dstAttr, ctx.attr))
        ctx.sendToSrc(message)
        ctx.sendToDst(message)
      },
      (left, right) => left ++ right,
      fields)
    val vertices = messages.collect().sortBy(_._1).map { case (id, values) =>
      s"[$id,${values.sorted.map(q).mkString("[", ",", "]")}]"
    }.mkString("[", ",", "]")
    s"{\"fields\":${q(name)},\"vertices\":$vertices}"
  }

  val empty = Graph[String, String](
    sc.parallelize(Seq.empty[(VertexId, String)], 1),
    sc.parallelize(Seq.empty[Edge[String]], 1), "missing")
  val emptyMapped = empty.mapTriplets[String](
    (t: EdgeTriplet[String, String]) => edgeText(t.srcAttr, t.dstAttr, t.attr),
    TripletFields.All)
  val emptyMessages = empty.aggregateMessages[String](
    ctx => { ctx.sendToSrc("message"); ctx.sendToDst("message") },
    (left, right) => left + right,
    TripletFields.All)

  val result = s"{\"map_triplets\":${mapped.mkString("[", ",", "]")}," +
    s"\"aggregate_messages\":${aggregated.mkString("[", ",", "]")}," +
    s"\"empty_mapped_edge_count\":${emptyMapped.edges.count()}," +
    s"\"empty_message_count\":${emptyMessages.count()}}"
  val out = new PrintWriter("/evidence/triplet-fields-results.json")
  out.print(result)
  out.close()
}
System.exit(0)
