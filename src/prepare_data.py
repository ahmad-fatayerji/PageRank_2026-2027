"""One-time data preparation: WikiLinkGraphs ``.csv.gz`` -> splittable Parquet.

Why this job exists ("the .gz is not splittable")
-------------------------------------------------
The WikiLinkGraphs snapshot ships as a single gzip file (2.4 GB compressed for
2018-03-01). Gzip is a stream format with no sync points, so Hadoop/Spark cannot
split it: **one task on one core** must decompress and parse the whole file,
whatever the cluster size. Re-reading it in every PageRank run would make that
single-core scan the bottleneck of every job.

So we pay for it **exactly once**, here:

1. read the ``.gz`` once (one task), with an explicit schema;
2. immediately ``repartition(P, "src")`` (hash) so that every later stage runs
   on P tasks in parallel;
3. write a staging Parquet copy; every statistic and output below is computed
   from that Parquet, never from the ``.gz`` again;
4. write the final outputs as Parquet (columnar, compressed, splittable).

No other job in the project reads the ``.gz``; they all read ``links/``.

Outputs (under ``--out``, default ``/data/parquet`` for 2018 and
``/data/parquet/<snapshot>`` otherwise)
---------------------------------------------------------------------------
* ``links/``  : ``(src int, dst int)``, deduplicated ``(src, dst)`` pairs,
  self-loops kept, sorted within partitions by ``(src, dst)``.
* ``titles/`` : ``(id int, title string)``, one title per id, taken from both
  the ``from`` and ``to`` columns.
* ``stats.json`` : row counts, N, dangling pages, Nantes degrees, runtime.

Parsing decisions
-----------------
* ``sep="\\t"``, ``header=True``, ``quote=""``: about 16k titles contain ``"``.
  The dump CSV-quotes them (``"James ""Bubber"" Miley"``). We read with no
  quote character, so that a malformed quote can never swallow a tab or a
  line and corrupt the ids. ``_clean_title`` then undoes the quoting on the
  title columns only.
* The file uses CRLF line endings; a trailing ``\\r`` is stripped from the
  last column defensively.
* Ids are read as strings and cast to ``int`` (IntegerType) only if they are
  all digits. **One id type everywhere**: int and long keys hash differently,
  which would silently break the co-partitioning of ``links`` and ``ranks``
  later. Wikipedia page ids fit in an int (max ~5.7e7 in 2018).
* Rows with a null or malformed id are dropped and counted.

Sampling (``sample`` subcommand)
--------------------------------
Reads ``links/`` (Parquet, never the ``.gz``) and writes a seeded **edge**
sample to ``links_10pct/``: an edge is kept iff
``pmod(xxhash64(src, dst, seed), 1e6) < fraction * 1e6``. The
sample must contain Nantes (id 67453) **with out-degree > 0**, otherwise PPR
from Nantes degenerates (all mass on Nantes, redistributed to itself). If the
sample with ``seed`` does not satisfy this, the job retries with ``seed+1``,
``seed+2``... up to ``--max-retries`` attempts and fails loudly if none works.
The seed actually used is recorded in the stats JSON. The sample depends only
on (edges, seed, fraction), not on file layout or core count, unlike
``DataFrame.sample`` which seeds each input split.

Usage
-----
::

    spark-submit src/prepare_data.py convert \\
        --input /data/raw/enwiki.wikilink_graph.2018-03-01.csv.gz --out /data/parquet
    spark-submit src/prepare_data.py sample --base /data/parquet --fraction 0.1 --seed 42
    # 2008 bonus:
    spark-submit src/prepare_data.py convert --snapshot 2008   # -> /data/parquet/2008

Only the PySpark DataFrame API is used (no RDDs).
"""

from __future__ import annotations

import argparse
import json
import logging
import os
import sys
import time

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import IntegerType, StringType, StructField, StructType

NANTES_ID = 67453
DEFAULT_SNAPSHOT = "2018"
DEFAULT_DATA_ROOT = os.environ.get("DATA_ROOT", "/data")

log = logging.getLogger("prepare_data")

# Explicit schema of the WikiLinkGraphs TSV. Ids are read as strings first so
# that malformed values can be detected and counted, then cast to int.
RAW_SCHEMA = StructType(
    [
        StructField("page_id_from", StringType(), True),
        StructField("page_title_from", StringType(), True),
        StructField("page_id_to", StringType(), True),
        StructField("page_title_to", StringType(), True),
    ]
)

ID_RE = r"^[0-9]+$"


# --------------------------------------------------------------------------- #
# Spark session
# --------------------------------------------------------------------------- #
def build_spark(app_name: str, shuffle_partitions: int) -> SparkSession:
    """Use the project's ``src.config.get_spark`` if present, else a local builder.

    Whichever path is taken, AQE and auto-broadcast are disabled (AGENTS.md §2).
    """
    try:
        from src.config import get_spark  # type: ignore
    except ImportError:
        get_spark = None
    if get_spark is not None:
        spark = get_spark(app_name, shuffle_partitions)
    else:
        spark = (
            SparkSession.builder.appName(app_name)
            .config("spark.sql.adaptive.enabled", "false")
            .config("spark.sql.autoBroadcastJoinThreshold", "-1")
            .config("spark.sql.shuffle.partitions", str(shuffle_partitions))
            .getOrCreate()
        )
    spark.conf.set("spark.sql.adaptive.enabled", "false")
    spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "-1")
    spark.conf.set("spark.sql.shuffle.partitions", str(shuffle_partitions))
    return spark


# --------------------------------------------------------------------------- #
# Filesystem helpers (Hadoop FS through the JVM: works for file://, hdfs://, gs://)
# --------------------------------------------------------------------------- #
def _hadoop_fs(spark: SparkSession, path: str):
    jvm = spark._jvm
    jpath = jvm.org.apache.hadoop.fs.Path(path)
    fs = jpath.getFileSystem(spark._jsc.hadoopConfiguration())
    return fs, jpath


def write_json(spark: SparkSession, path: str, obj: dict) -> None:
    fs, jpath = _hadoop_fs(spark, path)
    out = fs.create(jpath, True)
    try:
        out.write(bytearray(json.dumps(obj, indent=2, sort_keys=False).encode("utf-8")))
    finally:
        out.close()


def delete_path(spark: SparkSession, path: str) -> None:
    fs, jpath = _hadoop_fs(spark, path)
    if fs.exists(jpath):
        fs.delete(jpath, True)


def path_size_bytes(spark: SparkSession, path: str) -> int:
    fs, jpath = _hadoop_fs(spark, path)
    if not fs.exists(jpath):
        return 0
    return int(fs.getContentSummary(jpath).getLength())


# --------------------------------------------------------------------------- #
# Graph statistics
# --------------------------------------------------------------------------- #
def graph_stats(links: DataFrame, titles: DataFrame | None = None) -> dict:
    """N, dangling pages, self-loops and Nantes degrees of an edge list."""
    links = links.select("src", "dst")
    edges = links.count()
    self_loops = links.filter(F.col("src") == F.col("dst")).count()

    srcs = links.select(F.col("src").alias("id")).distinct()
    dsts = links.select(F.col("dst").alias("id")).distinct()
    n_src = srcs.count()
    n_dst = dsts.count()
    n_pages = srcs.union(dsts).distinct().count()

    nantes_out = links.filter(F.col("src") == NANTES_ID).count()
    nantes_in = links.filter(F.col("dst") == NANTES_ID).count()
    nantes_title = None
    if titles is not None:
        row = titles.filter(F.col("id") == NANTES_ID).select("title").first()
        nantes_title = row["title"] if row else None

    return {
        "edges": edges,
        "self_loops": self_loops,
        "N": n_pages,
        "pages_with_out_links": n_src,
        "pages_with_in_links": n_dst,
        "dangling_pages": n_pages - n_src,  # no outgoing link
        "pages_without_in_links": n_pages - n_dst,
        "nantes": {
            "id": NANTES_ID,
            "title": nantes_title,
            "present": (nantes_out + nantes_in) > 0,
            "out_degree": nantes_out,
            "in_degree": nantes_in,
        },
    }


def _log_stats(title: str, stats: dict) -> None:
    text = json.dumps(stats, indent=2)
    print(f"===== {title} =====\n{text}", flush=True)


# --------------------------------------------------------------------------- #
# convert: .gz -> Parquet
# --------------------------------------------------------------------------- #
def read_raw(spark: SparkSession, path: str) -> DataFrame:
    """Read the WikiLinkGraphs TSV (gz or plain) with the explicit schema."""
    return (
        spark.read.option("sep", "\t")
        .option("header", "true")
        .option("quote", "")  # titles contain '"': disable quoting entirely
        .option("escape", "")
        .option("mode", "PERMISSIVE")
        .schema(RAW_SCHEMA)
        .csv(path)
    )


def _to_int(col: str) -> F.Column:
    """Digits-only string -> int; anything else (empty, text, overflow) -> null."""
    c = F.trim(F.col(col))
    as_int = F.expr(f"try_cast(trim({col}) AS INT)")  # null on overflow, even with ANSI on
    return F.when(c.rlike(ID_RE), as_int).otherwise(F.lit(None).cast(IntegerType()))


def _clean_title(col: str) -> F.Column:
    """Strip the CRLF ``\\r`` and undo the CSV quoting of titles containing ``"``.

    The dump writes such titles CSV-style: ``"James ""Bubber"" Miley"``. We
    read with ``quote=""`` (so that a quote can never swallow a tab or a line
    and corrupt the ids), then unquote here: drop the outer quotes and turn
    ``""`` back into ``"``. Ids are unaffected either way.
    """
    t = F.regexp_replace(F.col(col), "\r$", "")
    quoted = t.rlike('^".*"$') & (F.length(t) >= 2)
    inner = t.substr(F.lit(2), F.length(t) - 2)
    return F.when(quoted, F.regexp_replace(inner, '""', '"')).otherwise(t)


def convert(args: argparse.Namespace) -> dict:
    t0 = time.time()
    spark = build_spark(f"prepare_data-convert-{args.snapshot}", args.partitions)
    out = args.out.rstrip("/")
    staging = f"{out}/_staging_edges"
    links_path = f"{out}/links"
    titles_path = f"{out}/titles"

    # 1) The only read of the .gz: one task, then spread over P partitions and
    #    persist as Parquet. Everything below reads the staging Parquet.
    log.info("Reading %s once (gzip is not splittable: single task)", args.input)
    raw = read_raw(spark, args.input)
    parsed = raw.select(
        _to_int("page_id_from").alias("src"),
        _clean_title("page_title_from").alias("src_title"),
        _to_int("page_id_to").alias("dst"),
        _clean_title("page_title_to").alias("dst_title"),
    )
    t_read = time.time()
    # Hash on src rather than round-robin: round-robin makes the single gz task
    # sort all its rows first (spark.sql.execution.sortBeforeRepartition), which
    # spills the whole file to disk several times; hashing streams.
    parsed.repartition(args.partitions, "src").write.mode("overwrite").parquet(staging)
    read_s = time.time() - t_read
    log.info("gz -> staging Parquet in %.1f s", read_s)

    edges_all = spark.read.parquet(staging)
    rows_read = edges_all.count()
    valid = edges_all.filter(F.col("src").isNotNull() & F.col("dst").isNotNull())
    rows_valid = valid.count()
    rows_dropped = rows_read - rows_valid
    log.info("rows read=%d, dropped (null/malformed id)=%d", rows_read, rows_dropped)
    if rows_dropped:
        sample_bad = (
            edges_all.filter(F.col("src").isNull() | F.col("dst").isNull()).limit(5).collect()
        )
        log.warning("examples of dropped rows: %s", sample_bad)

    # 2) links: deduplicated (src int, dst int); self-loops are kept.
    #    distinct() shuffles on (src, dst) into P = spark.sql.shuffle.partitions.
    links = (
        valid.select("src", "dst")
        .distinct()
        .sortWithinPartitions("src", "dst")  # better Parquet compression
    )
    links.write.mode("overwrite").parquet(links_path)

    # 3) titles: (id int, title string), from both endpoints, one title per id.
    #    A single groupBy (one shuffle); min != max flags ids with several titles.
    ids_titles = valid.select(
        F.col("src").alias("id"), F.col("src_title").alias("title")
    ).union(valid.select(F.col("dst").alias("id"), F.col("dst_title").alias("title")))
    titles_per_id = (
        ids_titles.filter(F.col("title").isNotNull())
        .groupBy("id")
        .agg(F.min("title").alias("title"), F.max("title").alias("title_max"))
        .persist()
    )
    titles_per_id.select("id", "title").sortWithinPartitions("id").write.mode(
        "overwrite"
    ).parquet(titles_path)
    several = titles_per_id.filter(F.col("title") != F.col("title_max"))
    ids_with_several_titles = several.count()
    if ids_with_several_titles:
        log.warning(
            "%d ids have several titles (kept the smallest); e.g. %s",
            ids_with_several_titles,
            [tuple(r) for r in several.limit(5).collect()],
        )
    titles_per_id.unpersist()

    # 4) statistics, computed from the written Parquet.
    links_pq = spark.read.parquet(links_path)
    titles_pq = spark.read.parquet(titles_path)
    gstats = graph_stats(links_pq, titles_pq)

    if not args.keep_staging:
        delete_path(spark, staging)

    stats = {
        "snapshot": args.snapshot,
        "input": args.input,
        "output": out,
        "partitions": args.partitions,
        "rows_read": rows_read,
        "rows_dropped_malformed": rows_dropped,
        "edges_before_dedup": rows_valid,
        "duplicates_removed": rows_valid - gstats["edges"],
        "titles": titles_pq.count(),
        "ids_with_several_titles": ids_with_several_titles,
        **gstats,
        "schema_links": links_pq.schema.simpleString(),
        "schema_titles": titles_pq.schema.simpleString(),
        "parquet_bytes": {
            "links": path_size_bytes(spark, links_path),
            "titles": path_size_bytes(spark, titles_path),
        },
        "gz_read_and_stage_seconds": round(read_s, 1),
        "total_seconds": round(time.time() - t0, 1),
    }
    write_json(spark, f"{out}/stats.json", stats)
    _log_stats(f"convert stats ({args.snapshot})", stats)
    return stats


# --------------------------------------------------------------------------- #
# sample: links/ -> links_10pct/
# --------------------------------------------------------------------------- #
SAMPLE_BUCKETS = 1_000_000


def _edge_in_sample(fraction: float, seed: int) -> F.Column:
    """Keep an edge iff hash(src, dst, seed) falls in the first ``fraction`` buckets.

    Unlike ``DataFrame.sample`` (seeded per input partition, so the result
    depends on how files are packed into splits, i.e. on the core count),
    this depends only on the edge and the seed: the same sample on a laptop
    and on Dataproc.
    """
    h = F.pmod(F.xxhash64(F.col("src"), F.col("dst"), F.lit(seed)), F.lit(SAMPLE_BUCKETS))
    return h < F.lit(int(round(fraction * SAMPLE_BUCKETS)))


def sample(args: argparse.Namespace) -> dict:
    t0 = time.time()
    spark = build_spark("prepare_data-sample", args.partitions)
    base = args.base.rstrip("/")
    in_path = args.input or f"{base}/links"
    pct = int(round(args.fraction * 100))
    out_path = args.out or f"{base}/links_{pct}pct"
    name = out_path.rstrip("/").split("/")[-1]

    links = spark.read.parquet(in_path).select("src", "dst")
    attempts = []
    chosen = None
    for k in range(args.max_retries):
        seed = args.seed + k
        s = links.filter(_edge_in_sample(args.fraction, seed))
        nantes_out = s.filter(F.col("src") == NANTES_ID).count()
        attempts.append({"seed": seed, "nantes_out_degree": nantes_out})
        log.info("sample seed=%d: Nantes out-degree=%d", seed, nantes_out)
        if nantes_out > 0:
            chosen = seed
            break
    if chosen is None:
        raise RuntimeError(
            f"No seed in [{args.seed}, {args.seed + args.max_retries}) gives Nantes "
            f"({NANTES_ID}) an out-degree > 0 in a {args.fraction} edge sample: {attempts}"
        )

    (
        links.filter(_edge_in_sample(args.fraction, chosen))
        .repartition(args.partitions)
        .sortWithinPartitions("src", "dst")
        .write.mode("overwrite")
        .parquet(out_path)
    )

    s_pq = spark.read.parquet(out_path)
    titles = None
    titles_path = f"{base}/titles"
    try:
        titles = spark.read.parquet(titles_path)
    except Exception:  # noqa: BLE001 - titles are optional for the sample stats
        log.warning("no titles at %s", titles_path)
    gstats = graph_stats(s_pq, titles)

    # Hard requirement (AGENTS.md rule 9): Nantes present with out-degree > 0.
    assert gstats["nantes"]["present"], "Nantes missing from the sample"
    assert gstats["nantes"]["out_degree"] > 0, "Nantes has out-degree 0 in the sample"

    stats = {
        "input": in_path,
        "output": out_path,
        "fraction": args.fraction,
        "seed_requested": args.seed,
        "seed_used": chosen,
        "attempts": attempts,
        "partitions": args.partitions,
        **gstats,
        "schema_links": s_pq.schema.simpleString(),
        "parquet_bytes": path_size_bytes(spark, out_path),
        "total_seconds": round(time.time() - t0, 1),
    }
    write_json(spark, f"{base}/stats_{name}.json", stats)
    _log_stats(f"sample stats ({name})", stats)
    return stats


# --------------------------------------------------------------------------- #
# CLI
# --------------------------------------------------------------------------- #
def _default_base(snapshot: str) -> str:
    root = f"{DEFAULT_DATA_ROOT}/parquet"
    return root if snapshot == DEFAULT_SNAPSHOT else f"{root}/{snapshot}"


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    p = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    sub = p.add_subparsers(dest="cmd", required=True)

    c = sub.add_parser("convert", help="read the .gz once and write Parquet links/ + titles/")
    c.add_argument("--snapshot", default=DEFAULT_SNAPSHOT, help="label, e.g. 2018 or 2008")
    c.add_argument("--input", help="TSV(.gz); default /data/raw/enwiki.wikilink_graph.<snapshot>-03-01.csv.gz")
    c.add_argument("--out", help="output dir; default /data/parquet (2018) or /data/parquet/<snapshot>")
    c.add_argument("--partitions", type=int, default=64, help="Parquet partitions / shuffle partitions")
    c.add_argument("--keep-staging", action="store_true", help="keep the intermediate staging Parquet")

    s = sub.add_parser("sample", help="seeded edge sample of links/ (never reads the .gz)")
    s.add_argument("--snapshot", default=DEFAULT_SNAPSHOT)
    s.add_argument("--base", help="dir holding links/ and titles/; default as for convert")
    s.add_argument("--input", help="links Parquet; default <base>/links")
    s.add_argument("--out", help="output dir; default <base>/links_<pct>pct")
    s.add_argument("--fraction", "--sample-fraction", type=float, default=0.1)
    s.add_argument("--seed", type=int, default=42)
    s.add_argument("--max-retries", type=int, default=10, help="seeds tried: seed..seed+max_retries-1")
    s.add_argument("--partitions", type=int, default=16)

    args = p.parse_args(argv)
    if args.cmd == "convert":
        args.input = args.input or (
            f"{DEFAULT_DATA_ROOT}/raw/enwiki.wikilink_graph.{args.snapshot}-03-01.csv.gz"
        )
        args.out = args.out or _default_base(args.snapshot)
    else:
        args.base = args.base or _default_base(args.snapshot)
        if not 0 < args.fraction <= 1:
            p.error("--fraction must be in (0, 1]")
    return args


def main(argv: list[str] | None = None) -> int:
    logging.basicConfig(
        level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s"
    )
    args = parse_args(argv)
    if args.cmd == "convert":
        convert(args)
    else:
        sample(args)
    return 0


if __name__ == "__main__":
    sys.exit(main())
