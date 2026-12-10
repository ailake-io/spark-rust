// Runs every query of $SPARK_DIFF_IN (JSON lines with "sql") through Spark and
// writes one JSON line per query to $SPARK_DIFF_OUT. Each query is wrapped as
// SELECT typeof(cN), CAST(cN AS STRING) ... FROM (query) AS t(c0, ...), the
// same wrapping engine-sql's `spark_diff` example uses.
// Usage: SPARK_DIFF_IN=... SPARK_DIFF_OUT=... spark-shell --master 'local[1]' -I spark_side.scala
import java.io.PrintWriter
import scala.io.Source

def quote(s: String): String = {
  if (s == null) return "null"
  val out = new StringBuilder("\"")
  for (ch <- s) ch match {
    case '"' => out.append("\\\"")
    case '\\' => out.append("\\\\")
    case '\n' => out.append("\\n")
    case '\r' => out.append("\\r")
    case '\t' => out.append("\\t")
    case other if other < ' ' => out.append("\\u%04x".format(other.toInt))
    case other => out.append(other)
  }
  out.append("\"").toString
}

val sqlPattern = "\"sql\": \"((?:[^\"\\\\]|\\\\.)*)\"".r
def unquote(s: String): String = {
  val out = new StringBuilder
  var i = 0
  while (i < s.length) {
    if (s(i) == '\\' && i + 1 < s.length) {
      s(i + 1) match {
        case 'n' => out += '\n'
        case 't' => out += '\t'
        case 'r' => out += '\r'
        case 'u' => out += Integer.parseInt(s.substring(i + 2, i + 6), 16).toChar; i += 4
        case c => out += c
      }
      i += 2
    } else { out += s(i); i += 1 }
  }
  out.toString
}

spark.sparkContext.setLogLevel("OFF")
spark.conf.set("spark.sql.session.timeZone", "UTC")
// Off by default in 4.3; the engine supports both types.
spark.conf.set("spark.sql.timeType.enabled", "true")
spark.conf.set("spark.sql.timestampNanosTypes.enabled", "true")
val writer = new PrintWriter(sys.env("SPARK_DIFF_OUT"), "UTF-8")
for ((line, index) <- Source.fromFile(sys.env("SPARK_DIFF_IN"), "UTF-8").getLines().zipWithIndex) {
  val sql = unquote(sqlPattern.findFirstMatchIn(line).get.group(1))
  val result = try {
    val width = spark.sql(sql).schema.length
    val names = (0 until width).map(i => s"c$i")
    val columns = names.flatMap(n => Seq(s"typeof($n)", s"CAST($n AS STRING)")).mkString(", ")
    val rows = spark.sql(s"SELECT $columns FROM ($sql) AS t(${names.mkString(", ")})").collect()
    val types = if (rows.isEmpty) Seq.empty[String] else (0 until width).map(i => rows(0).getString(2 * i))
    val values = rows.map(r => (0 until width).map(i => quote(r.getString(2 * i + 1))).mkString("[", ",", "]"))
    s"""{"i":$index,"ok":true,"types":${types.map(quote).mkString("[", ",", "]")},"rows":${values.mkString("[", ",", "]")}}"""
  } catch {
    case e: Throwable =>
      val message = Option(e.getMessage).getOrElse(e.toString).split("\n")(0)
      s"""{"i":$index,"ok":false,"error":${quote(message.take(300))}}"""
  }
  writer.println(result)
}
writer.close()
System.exit(0)
