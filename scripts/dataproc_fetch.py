"""Stream a WikiLinkGraphs snapshot from Zenodo straight into GCS and verify its MD5.

Runs as a (Spark-less) ``gcloud dataproc jobs submit pyspark`` job on the prep cluster's
master, so the 2.4 GB file goes Zenodo -> Google network -> GCS, never through the user's
home connection. Also works anywhere ``gcloud`` is logged in (e.g. Cloud Shell):

    python3 dataproc_fetch.py --year 2018 --dest gs://BUCKET/raw

Standard library only. The object is ``<dest>/enwiki.wikilink_graph.<year>-03-01.csv.gz``.
If it already exists with the pinned size it is kept; after an upload whose MD5 or size
differs from the pinned values the object is deleted and the job fails.
"""
from __future__ import annotations

import argparse
import hashlib
import shutil
import subprocess
import sys
import time
import urllib.request

RECORD = 2539424
UA = "Mozilla/5.0 (compatible; pagerank-data-fetch/1.0)"
PINNED = {  # year: (md5, bytes), as in docs/data.md and scripts/download_data.sh
    "2018": ("e40dd3800f23777816ce55086c9372d2", 2397200707),
    "2008": ("5d9b662ba291c7ade65eeb939968928d", 643111066),
}
CHUNK = 8 << 20


def _cp_cmd(dest: str) -> list[str]:
    if shutil.which("gcloud"):
        return ["gcloud", "storage", "cp", "-", dest]
    return ["gsutil", "-q", "cp", "-", dest]


def _size(uri: str) -> int | None:
    if shutil.which("gcloud"):
        cmd = ["gcloud", "storage", "objects", "describe", uri, "--format=value(size)"]
    else:
        cmd = ["gsutil", "du", uri]
    out = subprocess.run(cmd, capture_output=True, text=True)
    if out.returncode != 0 or not out.stdout.strip():
        return None
    return int(out.stdout.split()[0])


def _rm(uri: str) -> None:
    cmd = ["gcloud", "storage", "rm", uri] if shutil.which("gcloud") else ["gsutil", "rm", uri]
    subprocess.run(cmd, check=False)


def fetch(year: str, dest: str, attempts: int = 3) -> str:
    name = f"enwiki.wikilink_graph.{year}-03-01.csv.gz"
    url = f"https://zenodo.org/api/records/{RECORD}/files/{name}/content"
    uri = f"{dest.rstrip('/')}/{name}"
    md5_exp, size_exp = PINNED[year]
    if _size(uri) == size_exp:
        print(f"{uri} already present ({size_exp} bytes): skipped", flush=True)
        return uri
    for attempt in range(1, attempts + 1):
        print(f"[{attempt}/{attempts}] {url} -> {uri}", flush=True)
        md5, n, t0 = hashlib.md5(), 0, time.time()
        proc = subprocess.Popen(_cp_cmd(uri), stdin=subprocess.PIPE)
        try:
            req = urllib.request.Request(url, headers={"User-Agent": UA})
            with urllib.request.urlopen(req, timeout=120) as resp:
                while True:
                    buf = resp.read(CHUNK)
                    if not buf:
                        break
                    md5.update(buf)
                    proc.stdin.write(buf)
                    n += len(buf)
                    if n // CHUNK % 32 == 0:                      # every 256 MB
                        print(f"  {n / 1e9:.2f} GB, {n / 1e6 / (time.time() - t0):.0f} MB/s", flush=True)
        except Exception as exc:  # network error: abort this upload and retry from scratch
            print(f"  download failed: {exc!r}", flush=True)
            proc.kill()
            proc.wait()
            time.sleep(10 * attempt)
            continue
        proc.stdin.close()
        if proc.wait() != 0:
            print("  upload failed", flush=True)
            continue
        got = md5.hexdigest()
        if got == md5_exp and n == size_exp:
            print(f"OK {uri} md5={got} bytes={n} in {time.time() - t0:.0f}s", flush=True)
            return uri
        print(f"  MISMATCH md5={got} (expected {md5_exp}), bytes={n} (expected {size_exp})",
              flush=True)
        _rm(uri)
    raise SystemExit(f"could not fetch {name} after {attempts} attempts")


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    ap.add_argument("--year", choices=sorted(PINNED), default="2018")
    ap.add_argument("--dest", required=True, help="gs://bucket/raw")
    args = ap.parse_args(argv)
    fetch(args.year, args.dest)
    return 0


if __name__ == "__main__":
    sys.exit(main())
