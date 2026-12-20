from pyspark.sql import SparkSession, functions as F
from graphframes import GraphFrame

spark = (SparkSession.builder.master("local[2]").appName("graphframes_analysis")
    .config("spark.sql.shuffle.partitions", "8")
    .config("spark.hadoop.fs.s3a.endpoint", "http://minio:9000")
    .config("spark.hadoop.fs.s3a.access.key", "minioadmin")
    .config("spark.hadoop.fs.s3a.secret.key", "minioadmin")
    .config("spark.hadoop.fs.s3a.path.style.access", "true")
    .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
    .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
    .getOrCreate())
spark.sparkContext.setLogLevel("ERROR")
spark.sparkContext.setCheckpointDir("/tmp/gf_checkpoint")

v = spark.read.parquet("s3a://lake/gold/graph_input/vertices/").cache()
e = spark.read.parquet("s3a://lake/gold/graph_input/edges/").cache()
fac = (spark.read.option("multiLine", True)
       .json("s3a://lake/bronze/reference/facilities.json")
       .select("facility_id", "hospital_group", "type"))
g = GraphFrame(v, e)

# ---------- B. Controles ----------
print("=== Sommets par groupe et type ===")
v.groupBy("hospital_group", "type").count().orderBy("hospital_group", "type").show()

tr = e.filter("relationship = 'TRANSFERRED_TO'")
print("=== Aretes par relation ===")
e.groupBy("relationship").count().show()

tr_g = (tr.join(fac.select(F.col("facility_id").alias("src"), F.col("hospital_group").alias("g_src")), "src")
          .join(fac.select(F.col("facility_id").alias("dst"), F.col("hospital_group").alias("g_dst"),
                           F.col("type").alias("t_dst")), "dst", "left"))
inter = tr_g.filter("g_src != g_dst")
n_inter = inter.count()
n_inter_chu = inter.filter("t_dst = 'CHU'").count()
print("Transferts inter-groupes :", n_inter, "| vers un CHU :", n_inter_chu)
print("Transferts vers etablissement inexistant :", tr_g.filter("g_dst IS NULL").count())
print("Transferts vers soi-meme :", tr.filter("src = dst").count())

# ---------- C. Motifs ----------
fe = e.filter("relationship = 'TRANSFERRED_TO'").select("src", "dst", "visit_id", "patient_id", "event_time")
gt = GraphFrame(v.filter("type = 'FACILITY'"), fe.select("src", "dst", "visit_id", "patient_id", "event_time"))

chains = gt.find("(a)-[e1]->(b); (b)-[e2]->(c)").filter("a.id != b.id AND b.id != c.id AND a.id != c.id")
print("Chaines A->B->C (3 etablissements distincts) :", chains.count())

loops = gt.find("(a)-[e1]->(b); (b)-[e2]->(a)").filter("a.id < b.id")
print("Paires A<->B (boucles) :", loops.count())

print("=== Patients avec >= 4 transferts ===")
(fe.groupBy("patient_id").count().filter("count >= 4").orderBy(F.desc("count")).show(10))

# Admissions hors transfert : un ARRIVED qui suit un transfert du meme patient est exclu
adm = e.filter("relationship = 'ADMITTED_AT'").select("patient_id", F.col("dst").alias("fac"), "event_time")
multi = adm.groupBy("patient_id").agg(F.countDistinct("fac").alias("n_fac")).filter("n_fac >= 2")
print("Patients admis dans >= 2 etablissements :", multi.count())

print("=== Degres (graphe etablissement -> etablissement) ===")
print("Top 10 sortants :"); gt.outDegrees.orderBy(F.desc("outDegree")).show(10)
print("Top 10 entrants :"); gt.inDegrees.orderBy(F.desc("inDegree")).show(10)

cc = gt.connectedComponents()
print("Composantes connexes :", cc.select("component").distinct().count())
cc.groupBy("component").count().show()