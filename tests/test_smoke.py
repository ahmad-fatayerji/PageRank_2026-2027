"""Environment smoke tests: Spark runs and the mandatory configuration is enforced."""
import re

from pyspark.sql import functions as F

from src.config import get_spark, required_confs, resolve_master
from tests.conftest import TEST_PARTITIONS


def test_spark_runs_dataframe_job(spark):
    df = spark.range(0, 1000).withColumn("k", (F.col("id") % 10).cast("int"))
    out = df.groupBy("k").agg(F.count("*").alias("c")).orderBy("k").collect()
    assert [r["k"] for r in out] == list(range(10))
    assert all(r["c"] == 100 for r in out)


def test_mandatory_confs_are_set(spark):
    assert spark.conf.get("spark.sql.adaptive.enabled") == "false"
    assert spark.conf.get("spark.sql.autoBroadcastJoinThreshold") == "-1"
    assert spark.conf.get("spark.sql.shuffle.partitions") == str(TEST_PARTITIONS)


def test_groupby_exchange_uses_configured_partitions(spark):
    agg = spark.range(0, 100).withColumn("k", F.col("id") % 7).groupBy("k").count()
    plan = agg._jdf.queryExecution().executedPlan().toString()
    assert re.search(rf"hashpartitioning\(k#\d+L?, {TEST_PARTITIONS}\)", plan), plan
    assert "AdaptiveSparkPlan" not in plan


def test_get_spark_cannot_be_overridden(spark):
    try:
        same = get_spark("override-attempt", 8, master="local[2]",
                         extra_conf={"spark.sql.adaptive.enabled": "true",
                                     "spark.sql.autoBroadcastJoinThreshold": "10485760"})
        assert same.conf.get("spark.sql.adaptive.enabled") == "false"
        assert same.conf.get("spark.sql.autoBroadcastJoinThreshold") == "-1"
        assert same.conf.get("spark.sql.shuffle.partitions") == "8"
    finally:
        for key, value in required_confs(TEST_PARTITIONS).items():
            spark.conf.set(key, value)


def test_required_confs_rejects_bad_partitions():
    import pytest
    with pytest.raises(ValueError):
        required_confs(0)


# resolve_master: which master get_spark forces (pure function, no JVM needed).
def test_resolve_master_explicit_wins():
    env = {"SPARK_MASTER": "spark://x:7077", "PYSPARK_GATEWAY_PORT": "1234"}
    assert resolve_master("local[2]", env) == "local[2]"


def test_resolve_master_env_spark_master():
    assert resolve_master(None, {"SPARK_MASTER": "spark://x:7077"}) == "spark://x:7077"


def test_resolve_master_keeps_spark_submit_master():
    # Dataproc: spark-submit started the driver (gateway port set) and chose yarn; forcing
    # local[*] here ran the whole first 2-worker attempt on the master VM.
    assert resolve_master(None, {"PYSPARK_GATEWAY_PORT": "40123"}) is None


def test_resolve_master_plain_python_defaults_to_local():
    assert resolve_master(None, {}) == "local[*]"
