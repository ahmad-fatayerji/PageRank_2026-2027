"""Write results to a remote file system (``gs://`` on Dataproc) from code that uses ``open()``.

``src/main.py`` and ``src/analysis.py`` write their small outputs (CSV, Markdown, JSON, plans)
with plain Python file I/O on the driver. On Dataproc the driver runs on the master node, so a
local path would stay on a VM that is deleted after the run. When ``--out`` is a URI
(``gs://...``, ``hdfs://...``, ``file://...``) the job therefore:

1. writes everything to a temporary local folder on the driver (``staging_dir``);
2. copies every file to the URI at the end with the Hadoop FileSystem API (``upload_tree``),
   which Dataproc's GCS connector serves for ``gs://``.

Only the JVM's Hadoop FileSystem is used (no RDDs). Plain local paths are left untouched.
"""
from __future__ import annotations

import logging
import os
import re
import shutil
import tempfile

from pyspark.sql import SparkSession

log = logging.getLogger("remote_io")

_URI = re.compile(r"^[A-Za-z][A-Za-z0-9+.-]*://")


def is_remote(path: str | None) -> bool:
    """True for a URI with a scheme (gs://, hdfs://, file://); False for a plain local path."""
    return bool(path) and bool(_URI.match(path))


def join(base: str, *parts: str) -> str:
    """Join path parts with '/' for URIs (os.path.join would use '\\' on Windows)."""
    if not is_remote(base):
        return os.path.join(base, *parts)
    return "/".join([base.rstrip("/")] + [p.strip("/") for p in parts if p])


def _fs(spark: SparkSession, uri: str):
    jvm = spark._jvm
    jpath = jvm.org.apache.hadoop.fs.Path(uri)
    return jpath.getFileSystem(spark._jsc.hadoopConfiguration()), jpath


def _local_uri(path: str) -> str:
    return "file://" + os.path.abspath(path).replace(os.sep, "/")


def exists(spark: SparkSession, path: str) -> bool:
    """Existence check that works for local paths and URIs alike."""
    if not is_remote(path):
        return os.path.exists(path)
    fs, jpath = _fs(spark, path)
    return bool(fs.exists(jpath))


def upload_file(spark: SparkSession, local_path: str, uri: str) -> None:
    """Copy one local file to ``uri`` (overwrite)."""
    fs, dst = _fs(spark, uri)
    src = spark._jvm.org.apache.hadoop.fs.Path(_local_uri(local_path))
    fs.copyFromLocalFile(False, True, src, dst)


def upload_tree(spark: SparkSession, local_dir: str, uri: str) -> list[str]:
    """Copy every file under ``local_dir`` to ``uri/<relative path>`` (overwrite).

    File by file, so the result does not depend on whether ``uri`` already exists
    (``copyFromLocalFile`` on a directory nests it when the target exists).
    """
    copied = []
    for root, _dirs, files in os.walk(local_dir):
        for name in sorted(files):
            path = os.path.join(root, name)
            rel = os.path.relpath(path, local_dir).replace(os.sep, "/")
            target = join(uri, rel)
            upload_file(spark, path, target)
            copied.append(target)
    log.info("uploaded %d files from %s to %s", len(copied), local_dir, uri)
    return copied


def download_file(spark: SparkSession, uri: str, local_path: str) -> bool:
    """Copy ``uri`` to ``local_path``; False (and nothing written) if ``uri`` does not exist."""
    fs, src = _fs(spark, uri)
    if not fs.exists(src):
        return False
    os.makedirs(os.path.dirname(os.path.abspath(local_path)), exist_ok=True)
    dst = spark._jvm.org.apache.hadoop.fs.Path(_local_uri(local_path))
    fs.copyToLocalFile(False, src, dst, True)      # useRawLocalFileSystem: no .crc file
    return True


def staging_dir(prefix: str = "pagerank-out-") -> str:
    """A fresh local temporary folder on the driver."""
    return tempfile.mkdtemp(prefix=prefix)


def remove_staging(path: str) -> None:
    shutil.rmtree(path, ignore_errors=True)
