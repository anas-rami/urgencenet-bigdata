import org.apache.spark.graphx._
import org.apache.spark.rdd.RDD
import org.apache.spark.sql.functions._
import spark.implicits._

val hc = sc.hadoopConfiguration
hc.set("fs.s3a.endpoint", "http://minio:9000")
hc.set("fs.s3a.access.key", "minioadmin")
hc.set("fs.s3a.secret.key", "minioadmin")
hc.set("fs.s3a.path.style.access", "true")
hc.set("fs.s3a.connection.ssl.enabled", "false")
hc.set("fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")

val v = spark.read.parquet("s3a://lake/gold/graph_input/vertices/").filter($"type" === "FACILITY").select($"id", $"hospital_group")
val e = spark.read.parquet("s3a://lake/gold/graph_input/edges/").filter($"relationship" === "TRANSFERRED_TO").select($"src", $"dst")

// VertexId = partie numerique de "F-012" -> 12 (unique car un seul type de sommet ici)
def vid(s: String): Long = s.stripPrefix("F-").toLong

val vRDD: RDD[(VertexId, (String, String))] =
  v.rdd.map(r => (vid(r.getString(0)), (r.getString(0), r.getString(1))))
// une arete par transfert : les aretes paralleles donnent le poids (nombre de transferts)
val eRDD: RDD[Edge[Double]] =
  e.rdd.map(r => Edge(vid(r.getString(0)), vid(r.getString(1)), 1.0))

val full = Graph(vRDD, eRDD).cache()
println("Graphe complet : sommets = " + full.numVertices + " | aretes = " + full.numEdges)

def analyse(scope: String, g: Graph[(String, String), Double]) = {
  val t0 = System.currentTimeMillis()
  val cc = g.connectedComponents().vertices
  val pr = g.pageRank(0.0001).vertices
  val vdf = g.vertices.map { case (id, (f, grp)) => (id, f, grp) }.toDF("vid", "facility_id", "hospital_group")
  val res = vdf
    .join(g.degrees.toDF("vid", "degree"), Seq("vid"), "left")
    .join(g.inDegrees.toDF("vid", "in_degree"), Seq("vid"), "left")
    .join(g.outDegrees.toDF("vid", "out_degree"), Seq("vid"), "left")
    .join(cc.toDF("vid", "component"), Seq("vid"), "left")
    .join(pr.toDF("vid", "pagerank"), Seq("vid"), "left")
    .na.fill(0, Seq("degree", "in_degree", "out_degree"))
    .withColumn("scope", lit(scope))
    .drop("vid")
  res.cache()
  val n = res.count()
  println("Scope " + scope + " : " + n + " sommets, " + g.numEdges + " aretes, " + (System.currentTimeMillis() - t0) + " ms")
  res
}

val groups = Seq("GHT-Nord", "GHT-Atlantique", "GHT-Sud")
val perGroup = groups.map { grp =>
  analyse(grp, full.subgraph(vpred = (id, a) => a._2 == grp))
}
val all = analyse("ALL", full)

val result = perGroup.reduce(_ union _).union(all)
result.write.mode("overwrite").partitionBy("hospital_group")
  .parquet("s3a://lake/gold/graph_analysis/graphx_metrics/")

println("=== Top 10 par PageRank (graphe complet) ===")
all.orderBy(desc("pagerank")).show(10, false)
println("=== Composantes par groupe ===")
result.filter($"scope" =!= "ALL").groupBy("scope", "component").count().show(50, false)
println("=== Degres graphe complet (pour comparaison GraphFrames) ===")
all.select("facility_id", "degree", "in_degree", "out_degree").orderBy(desc("degree")).show(10, false)

System.exit(0)