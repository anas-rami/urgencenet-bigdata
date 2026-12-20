from pyspark.sql import SparkSession

spark = (SparkSession.builder.master("local[1]").appName("verify_gold")
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
    .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
    .config("spark.hadoop.fs.s3a.endpoint", "http://minio:9000")
    .config("spark.hadoop.fs.s3a.access.key", "minioadmin")
    .config("spark.hadoop.fs.s3a.secret.key", "minioadmin")
    .config("spark.hadoop.fs.s3a.path.style.access", "true")
    .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
    .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
    .getOrCreate())
spark.sparkContext.setLogLevel("ERROR")

path = "s3a://lake/gold/kpi_facility_10min/"
df = spark.read.format("delta").load(path)
df.printSchema()
print("Nombre de lignes :", df.count())
df.show(10, truncate=False)

dups = df.groupBy("facility_id", "window_start").count().filter("count > 1").count()
print("Doublons (facility_id, window_start) :", dups)

spark.sql(f"DESCRIBE HISTORY delta.`{path}`").select(
    "version", "timestamp", "operation").show(20, truncate=False)