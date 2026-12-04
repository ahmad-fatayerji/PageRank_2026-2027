"""Spark session factory shared by every job and by the tests.

Always enforces the AGENTS.md section 2 settings:
  * spark.sql.adaptive.enabled = false          (AQE would rewrite the plan / partitions)
  * spark.sql.autoBroadcastJoinThreshold = -1   (no broadcast join on small inputs)
  * spark.sql.shuffle.partitions = n            (n == the repartition count used for co-partitioning)
"""
from __future__ import annotations

import os

from pyspark import SparkConf
from pyspark.sql import SparkSession

DEFAULT_MASTER = "local[*]"

REQUIRED_CONFS = {
    "spark.sql.adaptive.enabled": "false",
    "spark.sql.autoBroadcastJoinThreshold": "-1",
}


def required_confs(num_partitions: int) -> dict[str, str]:
    """The AGENTS.md section 2 settings for a given partition count."""
    if int(num_partitions) <= 0:
        raise ValueError(f"num_partitions must be > 0, got {num_partitions!r}")
    return {**REQUIRED_CONFS, "spark.sql.shuffle.partitions": str(int(num_partitions))}


def get_spark(app_name: str, num_partitions: int, master: str | None = None,
              extra_conf: dict[str, str] | None = None) -> SparkSession:
    """Build (or reuse) a SparkSession with the mandatory settings applied.

    master: explicit master URL; defaults to env SPARK_MASTER, else the master already set by
        ``spark-submit --master`` (e.g. yarn on Dataproc), else ``local[*]``.
    extra_conf: additional settings; they can never override the mandatory ones.
    """
    master = master or os.environ.get("SPARK_MASTER")
    if master is None and not SparkConf().contains("spark.master"):
        master = DEFAULT_MASTER          # plain `python ...`: no spark-submit master to keep
    confs = {**(extra_conf or {}), **required_confs(num_partitions)}

    builder = SparkSession.builder.appName(app_name)
    if master is not None:               # never override spark-submit's --master with local[*]
        builder = builder.master(master)
    for key, value in confs.items():
        builder = builder.config(key, value)
    spark = builder.getOrCreate()

    # getOrCreate() may return an existing session: re-apply the SQL settings at runtime.
    for key, value in required_confs(num_partitions).items():
        spark.conf.set(key, value)
    return spark
