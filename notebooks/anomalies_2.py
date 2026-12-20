from pyspark.sql import SparkSession, functions as F

spark = (SparkSession.builder.master("local[2]").appName("anomalies_2")
    .config("spark.sql.shuffle.partitions", "4")
    .config("spark.hadoop.fs.s3a.endpoint", "http://minio:9000")
    .config("spark.hadoop.fs.s3a.access.key", "minioadmin")
    .config("spark.hadoop.fs.s3a.secret.key", "minioadmin")
    .config("spark.hadoop.fs.s3a.path.style.access", "true")
    .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
    .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
    .getOrCreate())
spark.sparkContext.setLogLevel("ERROR")

BASE = "s3a://lake/gold/graph_analysis/"
MAX_TR_PATIENT = 4
MIN_IN_GROUP_SHARE = 0.5

e = spark.read.parquet("s3a://lake/gold/graph_input/edges/")
fac = (spark.read.option("multiLine", True)
       .json("s3a://lake/bronze/reference/facilities.json")
       .select("facility_id", "hospital_group", "type"))
tr = e.filter(F.col("relationship") == "TRANSFERRED_TO")

gs = fac.select(F.col("facility_id").alias("src"), F.col("hospital_group").alias("g_src"))
gd = fac.select(F.col("facility_id").alias("dst"), F.col("hospital_group").alias("g_dst"),
                F.col("type").alias("t_dst"))
trg = tr.join(gs, "src").join(gd, "dst", "left")

# R1 : patients avec >= 4 transferts
a1 = (tr.groupBy("patient_id").count().filter(F.col("count") >= MAX_TR_PATIENT)
      .join(tr.select("patient_id", "src").distinct()
            .join(fac.select(F.col("facility_id").alias("src"), F.col("hospital_group")), "src")
            .select("patient_id", "hospital_group").distinct(), "patient_id")
      .select(F.lit("PATIENT_NB_TRANSFERTS").alias("regle"),
              F.col("patient_id").alias("entite"), "hospital_group",
              F.concat(F.lit("transferts="), F.col("count")).alias("motif")))

# R2 : boucles A->B->A du meme patient
t1 = tr.select(F.col("patient_id").alias("p"), F.col("src").alias("a"), F.col("dst").alias("b"),
               F.col("event_time").alias("t1"))
t2 = tr.select(F.col("patient_id").alias("p2"), F.col("src").alias("b2"), F.col("dst").alias("a2"),
               F.col("event_time").alias("t2"))
loops = t1.join(t2, (t1.p == t2.p2) & (t1.b == t2.b2) & (t1.a == t2.a2) & (t2.t2 > t1.t1))
a2 = (loops.join(fac.select(F.col("facility_id").alias("a"), F.col("hospital_group")), "a")
      .select(F.lit("BOUCLE_A_B_A").alias("regle"), F.col("p").alias("entite"),
              "hospital_group",
              F.concat(F.col("a"), F.lit("->"), F.col("b"), F.lit("->"),
                       F.col("a")).alias("motif"))
      .distinct())

a3 = (trg.filter((F.col("g_src") != F.col("g_dst")) & (F.col("t_dst") != "CHU"))
      .select(F.lit("INTERGROUPE_NON_CHU").alias("regle"),
              F.col("visit_id").alias("entite"),
              F.col("g_src").alias("hospital_group"),
              F.concat(F.col("src"), F.lit("->"), F.col("dst")).alias("motif")))

share = (trg.groupBy("dst", "g_dst")
         .agg(F.count("*").alias("recus"),
              F.sum(F.when(F.col("g_src") == F.col("g_dst"), 1)
                    .otherwise(0)).alias("internes"))
         .withColumn("part", F.col("internes") / F.col("recus")))

a4 = (share.filter(F.col("part") < MIN_IN_GROUP_SHARE)
      .select(F.lit("PART_INTRA_GROUPE_FAIBLE").alias("regle"),
              F.col("dst").alias("entite"),
              F.col("g_dst").alias("hospital_group"),
              F.concat(F.lit("part="), F.round("part", 2),
                       F.lit(" sur "), F.col("recus")).alias("motif")))

anom = a1.unionByName(a2).unionByName(a3).unionByName(a4)
anom.cache()
anom.groupBy("regle").count().show(truncate=False)
anom.groupBy("regle", "hospital_group").count().orderBy("regle", "hospital_group").show(50, False)
anom.write.mode("overwrite").partitionBy("hospital_group").parquet(BASE + "anomalies/")

print("Transferts vers etablissement inexistant :", trg.filter(F.col("g_dst").isNull()).count())
print("Transferts vers soi-meme :", tr.filter(F.col("src") == F.col("dst")).count())
print("Exemples boucles :")
a2.show(5, False)
print("Exemples patients >= 4 :")
a1.orderBy(F.desc("motif")).show(5, False)
print("FIN anomalies_2")
