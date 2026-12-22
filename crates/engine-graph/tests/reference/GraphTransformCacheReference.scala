import org.apache.spark.graphx._
import org.apache.spark.storage.StorageLevel

sc.setLogLevel("ERROR")

def cached(level: StorageLevel): Boolean = level != StorageLevel.NONE
def show(label: String, graph: Graph[_, _]): Unit = {
  println(s"CACHE|$label|${cached(graph.vertices.getStorageLevel)}|${cached(graph.edges.getStorageLevel)}")
}

def fresh(): Graph[Int, Int] = Graph(
  sc.parallelize(Seq((1L, 10), (2L, 20), (3L, 30), (9L, 90)), 2),
  sc.parallelize(Seq(Edge(1L, 2L, 7), Edge(2L, 3L, 8)), 2),
  0)
show("base", fresh())
show("map_vertices_same", fresh().mapVertices((_, value) => value + 1))
show("map_vertices_changed", fresh().mapVertices((_, value) => value.toString))
show("map_edges_same", fresh().mapEdges(edge => edge.attr + 1))
show("map_edges_changed", fresh().mapEdges(edge => edge.attr.toString))
show("map_triplets_same", fresh().mapTriplets(triplet => triplet.attr + 1))
show("map_triplets_changed", fresh().mapTriplets(triplet => triplet.attr.toString))
show("map_triplets_fields", fresh().mapTriplets(triplet => triplet.attr + 1, TripletFields.Src))
show("reverse", fresh().reverse)
show("partition_by", fresh().partitionBy(PartitionStrategy.RandomVertexCut, 3))

def freshEdges(): Graph[Int, Int] = Graph.fromEdges(
  sc.parallelize(Seq(Edge(1L, 2L, 7), Edge(2L, 3L, 8)), 2), 0)
show("from_edges", freshEdges())
show("from_edges_map_vertices_same", freshEdges().mapVertices((_, value) => value + 1))
show("from_edges_map_vertices_changed", freshEdges().mapVertices((_, value) => value.toString))
show("from_edges_map_edges", freshEdges().mapEdges(edge => edge.attr + 1))
show("from_edges_map_triplets", freshEdges().mapTriplets(triplet => triplet.attr + 1))

System.out.flush()
