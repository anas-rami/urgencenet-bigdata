from pyspark.sql import SparkSession

spark = (SparkSession.builder.master("local[1]").appName("count_silver")
    .config("spark.hadoop.fs.s3a.endpoint", "http://minio:9000")
    .config("spark.hadoop.fs.s3a.access.key", "minioadmin")
    .config("spark.hadoop.fs.s3a.secret.key", "minioadmin")
    .config("spark.hadoop.fs.s3a.path.style.access", "true")
    .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
    .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
    .getOrCreate())
spark.sparkContext.setLogLevel("ERROR")

df = spark.read.parquet("s3a://lake/silver/urgences_clean/")
print("Lignes Silver :", df.count())
print("Distincts (visit_id, status) :", df.select("visit_id", "status").distinct().count())