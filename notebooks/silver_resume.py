from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField, StringType, IntegerType, DoubleType, TimestampType
)

spark = (
    SparkSession.builder
    .appName("silver_resume")
    .master("spark://spark-master:7077")
    .config("spark.cores.max", "4")
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
    .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
    .config("spark.hadoop.fs.s3a.endpoint", "http://minio:9000")
    .config("spark.hadoop.fs.s3a.path.style.access", "true")
    .config("spark.hadoop.fs.s3a.access.key", "minioadmin")
    .config("spark.hadoop.fs.s3a.secret.key", "minioadmin")
    .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
    .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
    .config("spark.sql.shuffle.partitions", "8")
    .config("spark.scheduler.mode", "FAIR")
    .config("spark.sql.autoBroadcastJoinThreshold", "-1")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")

urgences_schema = StructType([
    StructField("visit_id", StringType(), False),
    StructField("patient_id", StringType(), False),
    StructField("facility_id", StringType(), False),
    StructField("city", StringType(), False),
    StructField("status", StringType(), False),
    StructField("priority", IntegerType(), True),
    StructField("wait_minutes", IntegerType(), True),
    StructField("department", StringType(), False),
    StructField("desk_id", StringType(), True),
    StructField("transfer_to", StringType(), True),
    StructField("event_time", TimestampType(), False),
])

facilities_schema = StructType([
    StructField("facility_id", StringType(), False),
    StructField("name", StringType(), False),
    StructField("city", StringType(), False),
    StructField("hospital_group", StringType(), False),
    StructField("type", StringType(), False),
    StructField("beds", IntegerType(), False),
    StructField("latitude", DoubleType(), False),
    StructField("longitude", DoubleType(), False),
])

df_facilities = (
    spark.read.option("multiLine", True).schema(facilities_schema)
    .json("s3a://lake/bronze/reference/facilities.json")
    .select("facility_id", "hospital_group", "type", "beds")
)

df_kafka = (
    spark.readStream.format("kafka")
    .option("kafka.bootstrap.servers", "kafka:9092")
    .option("subscribe", "urgences")
    .option("startingOffsets", "earliest")
    .option("failOnDataLoss", "false")
    .option("maxOffsetsPerTrigger", 10000)
    .load()
)

df_dedup = (
    df_kafka
    .select(F.from_json(F.col("value").cast("string"), urgences_schema).alias("d"))
    .select("d.*")
    .withWatermark("event_time", "10 minutes")
    .dropDuplicates(["visit_id", "status"])
)

clean = (
    df_dedup.join(df_facilities, on="facility_id", how="left")
    .withColumn(
        "wait_band",
        F.when(F.col("wait_minutes").isNull(), None)
        .when(F.col("wait_minutes") < 15, "court")
        .when(F.col("wait_minutes") <= 45, "moyen")
        .otherwise("long"),
    )
    .withColumn("event_date", F.to_date("event_time"))
)

q = (
    clean.writeStream
    .queryName("silver_urgences_clean")
    .format("parquet")
    .outputMode("append")
    .partitionBy("city", "event_date")
    .option("path", "s3a://lake/silver/urgences_clean/")
    .option("checkpointLocation", "s3a://lake/checkpoints/silver_clean/")
    .trigger(processingTime="10 seconds")
    .start()
)
q.awaitTermination()