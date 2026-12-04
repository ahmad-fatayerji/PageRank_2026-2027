"""Trivial DataFrame job submitted to the standalone cluster to check workers execute tasks."""
import socket
import sys

sys.path.insert(0, "/app")

from pyspark.sql import functions as F  # noqa: E402

from src.config import get_spark  # noqa: E402

N = 8
spark = get_spark("cluster-smoke", N)
sc = spark.sparkContext
print(f"argv={sys.argv[1:]}")
print(f"master={sc.master} defaultParallelism={sc.defaultParallelism} driver={socket.gethostname()}")
for k in ("spark.sql.adaptive.enabled", "spark.sql.autoBroadcastJoinThreshold", "spark.sql.shuffle.partitions"):
    print(f"{k}={spark.conf.get(k)}")

df = spark.range(0, 1_000_000, numPartitions=N).withColumn("k", (F.col("id") % 10).cast("int"))
rows = df.groupBy("k").agg(F.sum("id").alias("s")).orderBy("k").collect()
total = sum(r["s"] for r in rows)
assert total == 1_000_000 * 999_999 // 2, total
# Executor hosts that ran tasks (DataFrame-only: a Python UDF reports the hostname).
hosts = (spark.range(0, 64, numPartitions=16)
         .select(F.udf(lambda _: socket.gethostname())("id").alias("h"))
         .distinct().collect())
print(f"sum OK={total}; executor hosts={sorted(r['h'] for r in hosts)}")
spark.stop()
