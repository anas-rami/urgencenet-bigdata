import json, time
from pyspark.sql import SparkSession

spark = (SparkSession.builder.appName("rdd_part2").master("spark://spark-master:7077")
    .config("spark.cores.max", "4")
    .config("spark.hadoop.fs.s3a.endpoint", "http://minio:9000")
    .config("spark.hadoop.fs.s3a.access.key", "minioadmin")
    .config("spark.hadoop.fs.s3a.secret.key", "minioadmin")
    .config("spark.hadoop.fs.s3a.path.style.access", "true")
    .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
    .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
    .getOrCreate())
sc = spark.sparkContext
sc.setLogLevel("ERROR")

t0 = time.time()
raw = sc.textFile("s3a://lake/bronze/history/urgences_history.jsonl")
ev = raw.map(json.loads)
care = ev.filter(lambda e: e["status"] == "CARE_STARTED")

by_city = care.map(lambda e: (e["city"], 1)).reduceByKey(lambda a, b: a + b)
print("Prises en charge par ville :", sorted(by_city.collect()))

avg = (care.map(lambda e: (e["city"], e["wait_minutes"]))
       .aggregateByKey((0, 0), lambda a, v: (a[0] + v, a[1] + 1),
                       lambda a, b: (a[0] + b[0], a[1] + b[1]))
       .mapValues(lambda s: round(s[0] / s[1], 2)))
print("Delai moyen par ville :", sorted(avg.collect()))

prio = (ev.filter(lambda e: e["status"] == "TRIAGED")
        .map(lambda e: (e["priority"], 1)).reduceByKey(lambda a, b: a + b))
print("Passages par priorite :", sorted(prio.collect()))

fac = care.map(lambda e: (e["facility_id"], 1)).reduceByKey(lambda a, b: a + b)
print("Top 5 etablissements :", fac.takeOrdered(5, key=lambda x: -x[1]))

print("Temps total RDD (s) :", round(time.time() - t0, 2))
print("=== LINEAGE ==="); print(fac.toDebugString().decode())

import time as _t; _t.sleep(300)
