from pyspark.sql import SparkSession, functions as F

spark = (SparkSession.builder.master("local[2]").appName("anomalies_1")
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
e = spark.read.parquet("s3a://lake/gold/graph_input/edges/")
tr = e.filter(F.col("relationship") == "TRANSFERRED_TO")

out_d = tr.groupBy("src").count().withColumnRenamed("src", "facility_id").withColumnRenamed("count", "gf_out")
in_d = tr.groupBy("dst").count().withColumnRenamed("dst", "facility_id").withColumnRenamed("count", "gf_in")
gf = (out_d.join(in_d, "facility_id", "outer").na.fill(0)
      .withColumn("gf_degree", F.col("gf_in") + F.col("gf_out")))

gx = (spark.read.parquet(BASE + "graphx_metrics/")
      .filter(F.col("scope") == "ALL")
      .select("facility_id", "hospital_group", "degree", "in_degree", "out_degree", "component", "pagerank"))

cmp = gx.join(gf, "facility_id", "left")
diff = cmp.filter((F.col("degree") != F.col("gf_degree")) |
                  (F.col("in_degree") != F.col("gf_in")) |
                  (F.col("out_degree") != F.col("gf_out")))
print("Etablissements compares :", cmp.count())
print("Ecarts GraphX vs GraphFrames :", diff.count())

metrics = cmp.select("facility_id", "hospital_group", "degree", "in_degree",
                     "out_degree", "pagerank", "component")
metrics.write.mode("overwrite").partitionBy("hospital_group").parquet(BASE + "facility_metrics/")
metrics.orderBy(F.desc("pagerank")).show(10, False)
print("FIN anomalies_1")