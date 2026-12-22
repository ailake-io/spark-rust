sc.setLogLevel("ERROR")

def emit(label: String, rdd: org.apache.spark.rdd.RDD[Int]): Unit = {
  val partitions = rdd.mapPartitionsWithIndex((partitionId, values) =>
    Iterator(s"$partitionId:${values.mkString(",")}")).collect().mkString("|")
  val values = rdd.collect().mkString(",")
  println(s"COLLECT|$label|${rdd.getNumPartitions}|$partitions|$values")
}

emit("even", sc.parallelize(0 until 8, 4))
emit("one_of_four", sc.parallelize(Seq(42), 4))
emit("three_of_five", sc.parallelize(Seq(1, 2, 3), 5))
emit("empty", sc.parallelize(Seq.empty[Int], 3))
System.out.flush()
