from pyspark.sql import SparkSession, functions as F

spark = (SparkSession.builder.master("local[1]").appName("export_subgraph")
    .config("spark.hadoop.fs.s3a.endpoint", "http://minio:9000")
    .config("spark.hadoop.fs.s3a.access.key", "minioadmin")
    .config("spark.hadoop.fs.s3a.secret.key", "minioadmin")
    .config("spark.hadoop.fs.s3a.path.style.access", "true")
    .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
    .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
    .getOrCreate())
spark.sparkContext.setLogLevel("ERROR")

G = "GHT-Sud"
BASE = "s3a://lake/gold/graph_analysis/"
m = spark.read.parquet(BASE + "facility_metrics/").filter(F.col("hospital_group") == G)
nodes = m.select("facility_id", "degree", "in_degree", "out_degree", "pagerank").toPandas()
nodes.to_csv("/home/jovyan/data/sub_nodes.csv", index=False)

ids = list(nodes["facility_id"])
e = (spark.read.parquet("s3a://lake/gold/graph_input/edges/")
     .filter(F.col("relationship") == "TRANSFERRED_TO")
     .filter(F.col("src").isin(ids) & F.col("dst").isin(ids))
     .groupBy("src", "dst").count().withColumnRenamed("count", "weight"))
edges = e.toPandas()
edges.to_csv("/home/jovyan/data/sub_edges.csv", index=False)
print("Noeuds :", len(nodes), "| Aretes agregees :", len(edges))
print("FIN export_subgraph")