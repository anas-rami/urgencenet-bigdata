from pyspark.sql import SparkSession, functions as F
from graphframes import GraphFrame

spark = (SparkSession.builder.master("local[2]").appName("gf_components")
    .config("spark.sql.shuffle.partitions", "4")
    .config("spark.sql.adaptive.enabled", "false")
    .config("spark.hadoop.fs.s3a.endpoint", "http://minio:9000")
    .config("spark.hadoop.fs.s3a.access.key", "minioadmin")
    .config("spark.hadoop.fs.s3a.secret.key", "minioadmin")
    .config("spark.hadoop.fs.s3a.path.style.access", "true")
    .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
    .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
    .getOrCreate())
spark.sparkContext.setLogLevel("ERROR")
spark.sparkContext.setCheckpointDir("/tmp/gf_checkpoint")

v = spark.read.parquet("s3a://lake/gold/graph_input/vertices/").filter("type = 'FACILITY'").select("id", "hospital_group")
e = (spark.read.parquet("s3a://lake/gold/graph_input/edges/")
     .filter("relationship = 'TRANSFERRED_TO'")
     .select("src", "dst").distinct())

gt = GraphFrame(v, e)
cc = gt.connectedComponents(algorithm="graphx")
print("Composantes connexes :", cc.select("component").distinct().count())
cc.groupBy("component").count().show()
cc.groupBy("hospital_group", "component").count().show()