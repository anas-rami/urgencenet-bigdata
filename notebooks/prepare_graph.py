from pyspark.sql import SparkSession, functions as F, Window

spark = (SparkSession.builder.master("local[2]").appName("prepare_graph")
    .config("spark.sql.shuffle.partitions", "8")
    .config("spark.hadoop.fs.s3a.endpoint", "http://minio:9000")
    .config("spark.hadoop.fs.s3a.access.key", "minioadmin")
    .config("spark.hadoop.fs.s3a.secret.key", "minioadmin")
    .config("spark.hadoop.fs.s3a.path.style.access", "true")
    .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
    .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
    .getOrCreate())
spark.sparkContext.setLogLevel("ERROR")

ev = spark.read.parquet("s3a://lake/silver/urgences_history/")
fac = (spark.read.option("multiLine", True)
       .json("s3a://lake/bronze/reference/facilities.json")
       .select("facility_id", "hospital_group", "type"))

# --- Sommets ---
v_fac = fac.select(F.col("facility_id").alias("id"),
                   F.lit("FACILITY").alias("type"), "hospital_group")

dept = (ev.select("facility_id", "department").distinct()
        .join(fac.select("facility_id", "hospital_group"), "facility_id")
        .withColumn("id", F.concat(F.lit("D-"), "facility_id", F.lit("-"), "department")))
v_dept = dept.select("id", F.lit("DEPARTMENT").alias("type"), "hospital_group")

w = Window.partitionBy("patient_id").orderBy("event_time")
first_adm = (ev.filter("status = 'ARRIVED'")
             .withColumn("rn", F.row_number().over(w)).filter("rn = 1")
             .join(fac.select("facility_id", "hospital_group"), "facility_id"))
v_pat = first_adm.select(F.col("patient_id").alias("id"),
                         F.lit("PATIENT").alias("type"), "hospital_group")

vertices = v_fac.unionByName(v_dept).unionByName(v_pat)

# --- Aretes ---
def edges(df, rel):
    return (df.withColumn("relationship", F.lit(rel))
              .withColumn("id", F.concat_ws("|", F.col("relationship"), F.col("src"), F.col("dst"),
                                            F.coalesce(F.col("visit_id"), F.lit("")))))

cols = ["id", "src", "dst", "relationship", "visit_id", "patient_id", "event_time"]

e_adm = edges(ev.filter("status = 'ARRIVED'").select(
    F.col("patient_id").alias("src"), F.col("facility_id").alias("dst"),
    "visit_id", "patient_id", "event_time"), "ADMITTED_AT").select(cols)

e_treat = edges(ev.select(
    F.col("patient_id").alias("src"),
    F.concat(F.lit("D-"), "facility_id", F.lit("-"), "department").alias("dst"),
    F.lit(None).cast("string").alias("visit_id"), "patient_id",
    F.lit(None).cast("timestamp").alias("event_time")).distinct(), "TREATED_IN").select(cols)

e_has = edges(dept.select(
    F.col("facility_id").alias("src"), F.col("id").alias("dst"),
    F.lit(None).cast("string").alias("visit_id"),
    F.lit(None).cast("string").alias("patient_id"),
    F.lit(None).cast("timestamp").alias("event_time")), "HAS_DEPARTMENT").select(cols)

e_tr = edges(ev.filter("status = 'TRANSFERRED'").select(
    F.col("facility_id").alias("src"), F.col("transfer_to").alias("dst"),
    "visit_id", "patient_id", "event_time"), "TRANSFERRED_TO").select(cols)

edges_df = e_adm.unionByName(e_treat).unionByName(e_has).unionByName(e_tr)

vertices.write.mode("overwrite").parquet("s3a://lake/gold/graph_input/vertices/")
edges_df.write.mode("overwrite").parquet("s3a://lake/gold/graph_input/edges/")

print("Sommets par type :"); vertices.groupBy("type").count().show()
print("Aretes par relation :"); edges_df.groupBy("relationship").count().show()
print("Collisions d'identifiants :", vertices.count() - vertices.select("id").distinct().count())