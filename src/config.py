"""Spark session factory shared by every job and by the tests.

Always enforces the AGENTS.md section 2 settings:
  * spark.sql.adaptive.enabled = false          (AQE would rewrite the plan / partitions)
  * spark.sql.autoBroadcastJoinThreshold = -1   (no broadcast join on small inputs)
  * spark.sql.shuffle.partitions = n            (n == the repartition count used for co-partitioning)
"""
from __future__ import annotations

import os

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


def resolve_master(master: str | None = None, environ=None) -> str | None:
    """The master URL to force on the builder, or None to keep the one spark-submit chose.

    Order: explicit argument, then env SPARK_MASTER, then, when the driver was started by
    spark-submit (it sets PYSPARK_GATEWAY_PORT for the Python process), None so that
    ``--master`` / spark-defaults (yarn on Dataproc) win; otherwise ``local[*]`` for a plain
    ``python ...`` run. ``SparkConf().contains("spark.master")`` cannot be used for this: before
    the JVM gateway exists, PySpark's SparkConf only sees settings made in Python, so it always
    reported False and forced local[*] on Dataproc.
    """
    env = os.environ if environ is None else environ
    if master:
        return master
    if env.get("SPARK_MASTER"):
        return env["SPARK_MASTER"]
    if env.get("PYSPARK_GATEWAY_PORT"):
        return None
    return DEFAULT_MASTER


def get_spark(app_name: str, num_partitions: int, master: str | None = None,
              extra_conf: dict[str, str] | None = None) -> SparkSession:
    """Build (or reuse) a SparkSession with the mandatory settings applied.

    master: explicit master URL; see resolve_master for the defaults (env SPARK_MASTER, the
        master chosen by spark-submit, else ``local[*]``).
    extra_conf: additional settings; they can never override the mandatory ones.
    """
    master = resolve_master(master)
    confs = {**(extra_conf or {}), **required_confs(num_partitions)}

    builder = SparkSession.builder.appName(app_name)
    if master is not None:               # None: keep spark-submit's --master (e.g. yarn)
        builder = builder.master(master)
    for key, value in confs.items():
        builder = builder.config(key, value)
    spark = builder.getOrCreate()

    # getOrCreate() may return an existing session: re-apply the SQL settings at runtime.
    for key, value in required_confs(num_partitions).items():
        spark.conf.set(key, value)
    return spark
