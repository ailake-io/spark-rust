sc.setLogLevel("ERROR")

def emit(label: String, rdd: org.apache.spark.rdd.RDD[Int]): Unit = {
  val parts = rdd.mapPartitionsWithIndex((partitionId, values) =>
    Iterator(s"$partitionId:${values.mkString(",")}")).collect().mkString("|")
  println(s"FLATMAP|$label|partitions=${rdd.getNumPartitions}|$parts|${rdd.collect().mkString(",")}")
}

val source = sc.parallelize(Seq(1, 2, 3, 4, 5), 3)
val expanded = source.flatMap {
  case 1 => Seq(10, 11)
  case 2 => Seq.empty[Int]
  case 3 => Seq(30)
  case 4 => Seq(-4, 4, -4)
  case 5 => Seq(50, 51)
}
val none = source.flatMap(_ => Seq.empty[Int])
val empty = sc.parallelize(Seq.empty[Int], 3).flatMap(value => Seq(value))
val calls = sc.longAccumulator("flatmap-lazy-function-calls")
val lazyExpanded = source.flatMap { value => calls.add(1); Seq(value) }
println(s"LAZY|before=${calls.value}")
emit("expanded", expanded)
emit("none", none)
emit("empty", empty)
val lazyCount = lazyExpanded.count()
println(s"LAZY|count=$lazyCount|after=${calls.value}")
System.out.flush()
