from pyspark.sql import SparkSession, functions as F

spark = (SparkSession.builder.master("local[2]").appName("gold_stream")
    .config("spark.sql.shuffle.partitions", "8")
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
    .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
    .config("spark.hadoop.fs.s3a.endpoint", "http://minio:9000")
    .config("spark.hadoop.fs.s3a.access.key", "minioadmin")
    .config("spark.hadoop.fs.s3a.secret.key", "minioadmin")
    .config("spark.hadoop.fs.s3a.path.style.access", "true")
    .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
    .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
    .getOrCreate())
spark.sparkContext.setLogLevel("WARN")

SILVER = "s3a://lake/silver/urgences_clean/"
GOLD = "s3a://lake/gold/kpi_facility_10min/"
CKPT = "s3a://lake/checkpoints/gold_kpi/"

schema = spark.read.parquet(SILVER).schema

silver = (spark.readStream.schema(schema)
    .option("maxFilesPerTrigger", 20)
    .parquet(SILVER))

kpi = (silver
    .withWatermark("event_time", "10 minutes")
    .groupBy(F.window("event_time", "10 minutes"),
             "facility_id", "city", "hospital_group")
    .agg(
        F.sum(F.when(F.col("status") == "ARRIVED", 1).otherwise(0)).alias("nb_passages"),
        F.avg(F.when(F.col("status") == "CARE_STARTED", F.col("wait_minutes"))).alias("avg_wait_minutes"))
    .select(F.col("window.start").alias("window_start"),
            F.col("window.end").alias("window_end"),
            "facility_id", "city", "hospital_group",
            "nb_passages", "avg_wait_minutes"))

q = (kpi.writeStream.format("delta")
    .outputMode("append")
    .option("checkpointLocation", CKPT)
    .trigger(processingTime="30 seconds")
    .queryName("gold_kpi")
    .start(GOLD))

q.awaitTermination()