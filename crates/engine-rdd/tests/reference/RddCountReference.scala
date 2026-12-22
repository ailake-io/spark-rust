sc.setLogLevel("ERROR")

def emit(label: String, rdd: org.apache.spark.rdd.RDD[Int]): Unit = {
  println(s"COUNT|$label|partitions=${rdd.getNumPartitions}|count=${rdd.count()}")
}

val regular = sc.parallelize(Seq(4, 4, -1, 9, 0, 0, 7, 2), 4)
val sparse = sc.parallelize(Seq(11, 12, 13), 5)
val empty = sc.parallelize(Seq.empty[Int], 3)
val filtered = regular.mapPartitionsWithIndex((partitionId, values) =>
  if (partitionId % 2 == 0) Iterator.empty else values)

emit("regular", regular)
emit("sparse", sparse)
emit("empty", empty)
emit("filtered", filtered)
System.out.flush()
