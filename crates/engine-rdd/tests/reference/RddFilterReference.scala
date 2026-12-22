sc.setLogLevel("ERROR")

def emit(label: String, rdd: org.apache.spark.rdd.RDD[Int]): Unit = {
  val parts = rdd.mapPartitionsWithIndex((partitionId, values) =>
    Iterator(s"$partitionId:${values.mkString(",")}")).collect().mkString("|")
  println(s"FILTER|$label|partitions=${rdd.getNumPartitions}|$parts|${rdd.collect().mkString(",")}")
}

val source = sc.parallelize(Seq(-4, -3, -2, -1, 0, 1, 2, 3), 4)
val all = source.filter(_ => true)
val none = source.filter(_ => false)
val even = source.filter(_ % 2 == 0)
val empty = sc.parallelize(Seq.empty[Int], 3).filter(_ => true)
val calls = sc.longAccumulator("filter-lazy-predicate-calls")
val lazyFiltered = source.filter { value => calls.add(1); value % 2 == 0 }
println(s"LAZY|before=${calls.value}")
emit("even", even)
emit("all", all)
emit("none", none)
emit("empty", empty)
val lazyCount = lazyFiltered.count()
println(s"LAZY|count=$lazyCount|after=${calls.value}")
System.out.flush()
