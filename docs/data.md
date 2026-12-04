# Data acquisition and preparation

Draft of the README "Data" section. Phase 1 of [`PLAN.md`](../PLAN.md).

## Source

WikiLinkGraphs (Consonni, Laniado, Montresor, ICWSM 2019), Zenodo record
[2539424](https://zenodo.org/records/2539424), doi:10.5281/zenodo.2539424.

| Snapshot | File | Size | MD5 |
|---|---|---|---|
| 2018-03-01 (main) | `enwiki.wikilink_graph.2018-03-01.csv.gz` | 2,397,200,707 B | `e40dd3800f23777816ce55086c9372d2` |
| 2008-03-01 (bonus) | `enwiki.wikilink_graph.2008-03-01.csv.gz` | 643,111,066 B | `5d9b662ba291c7ade65eeb939968928d` |

URL pattern: `https://zenodo.org/api/records/2539424/files/<file>/content`.

```bash
DATA_DIR=/path/to/PageRank_data scripts/download_data.sh        # 2018
DATA_DIR=/path/to/PageRank_data scripts/download_data.sh 2008   # bonus
```

The script resumes partial downloads (`curl -C -`). It checks the MD5 against
the one the Zenodo API publishes, and falls back to the pinned values above if
the API is unavailable.

The file is a tab-separated text file with a header row and **CRLF** line
endings, and it has four columns:
`page_id_from, page_title_from, page_id_to, page_title_to`.

## Why the `.gz` is read only once

A gzip stream has no sync points, so Spark cannot split it. One task on one
core has to decompress and parse the whole 2.4 GB file, whatever the cluster
size. `src/prepare_data.py convert` pays that cost **once**:

1. It reads the `.gz` with an explicit schema, in a single task.
2. It immediately calls `repartition(P, "src")` and writes a staging Parquet
   copy. It hashes on src instead of using round-robin, because round-robin
   would make the single task sort the whole file first.
3. It computes every output and statistic from Parquet.
4. It deletes the staging copy.

No other job reads the `.gz`. They all read `links/`, which is columnar,
compressed and splittable.

## Parsing decisions

- **`quote=""`** (together with `sep="\t"` and `header=True`): about 16,000
  titles contain `"`. The dump CSV-quotes them, as in
  `"James ""Bubber"" Miley"`. We read with no quote character, so a malformed
  quote can never swallow a tab or a line and corrupt the ids. The title
  columns are then unquoted (outer quotes removed, `""` turned back into
  `"`). Ids are not affected by this choice.
- **CRLF:** a trailing `\r` is stripped from the last column.
- **`int` ids everywhere:** ids are read as strings. A value that is all digits
  becomes `IntegerType` (`try_cast`). Anything else (empty, text, overflow)
  becomes null, and the row is dropped and counted in
  `rows_dropped_malformed`. Int and long keys hash differently, so a mix would
  silently break the co-partitioning of `links ⋈ ranks` later. Page ids fit
  in an int.
- **Deduplication:** `(src, dst)` pairs are deduplicated, and the number of
  removed duplicates is logged. PageRank sees a multigraph only through
  `deg(u)`, and networkx's `DiGraph` collapses duplicate edges anyway, so this
  keeps the Spark job and the tests consistent.
- **Self-loops are kept.** They are real links in the data, and the
  networkx/numpy references keep them too.
- **Titles:** `titles/` holds `(id int, title string)` with one title per id,
  taken from both endpoints. In the rare case where an id has several titles,
  the lexicographically smallest one is kept, and the count is reported as
  `ids_with_several_titles`.

## Outputs (`$DATA_DIR/parquet/`, mounted as `/data/parquet`)

| Path | Content |
|---|---|
| `links/` | `(src int, dst int)`, deduplicated, sorted within partitions |
| `titles/` | `(id int, title string)` |
| `stats.json` | rows read, malformed rows dropped, duplicates removed, edges, N, dangling pages, self-loops, Nantes title and degrees, Parquet sizes, runtime |
| `links_10pct/` | 10 % seeded edge sample |
| `stats_links_10pct.json` | the same graph statistics for the sample, plus `seed_used` |

`N` counts the distinct pages that are the source or target of at least one
link, which is the N of the PR teleport vector. A **dangling** page is one of
these N pages with no outgoing link.

The 2008 bonus uses `--snapshot 2008`, which writes to `/data/parquet/2008/`.

## 10 % sample

```bash
spark-submit src/prepare_data.py sample --fraction 0.1 --seed 42
```

- **What it samples:** a seeded hash **edge** sample of `links/`. An edge is
  kept if and only if `pmod(xxhash64(src, dst, seed), 10^6) < 0.1 · 10^6`.
  The job never reads the `.gz`.
- **Nantes check:** the sample must contain Nantes (67453) **with out-degree
  > 0**. Otherwise PPR from Nantes degenerates, since all the mass sits on
  Nantes and its dangling mass flows back to it.
- **Retries:** if seed 42 fails, the job tries 43, 44 and so on, up to
  `--max-retries`, and fails loudly if no seed works. The seed it actually
  used is stored as `seed_used`, and the final output is asserted again
  after it is written.
- **Reproducibility:** the sample depends only on the edges, the seed and the
  fraction. It does not depend on the Parquet file layout or the core count,
  so the laptop and Dataproc get the same sample. `DataFrame.sample` was not
  used because it seeds each input split, and how files are packed into
  splits depends on the core count.

## Test graphs

`python scripts/make_test_graphs.py` (pure Python) writes these to
`$DATA_DIR/test/`:

- **`tiny.tsv[.gz]`:** 8 pages and 14 rows, which give 13 edges after
  dedup. It contains:
  - a `"` in a title;
  - 2 dangling pages;
  - 1 page with no in-links;
  - a self-loop, a duplicate edge and a 3-cycle;
  - Nantes 67453, with out-degree 3 and in-degree 2.
- **`tiny_dirty.tsv.gz`:** the same graph plus 3 malformed rows, with CRLF
  line endings.
- **`random.tsv[.gz]`:** a seeded synthetic graph of about 2,000 pages and
  13k edges, including Nantes.

Each graph has expected statistics in `*_expected.json`.
`prepare_data.py` reproduces them exactly.

## Real statistics (2018-03-01)

These were measured locally in Docker: `pagerank-spark:3.5`, `local[*]` on
20 cores, driver 10g, Docker VM with 16 GB. They come from
`/data/parquet/stats.json` and `/data/parquet/stats_links_10pct.json`.

| | Full graph | 10 % sample (seed 42) |
|---|---|---|
| Rows read | 163,380,007 | – |
| Malformed rows dropped | 0 | – |
| Duplicate `(src, dst)` removed | 0 | – |
| Edges | 163,380,007 | 16,338,379 |
| Self-loops | 17,366 | 1,737 |
| N (distinct src ∪ dst) | 13,685,337 | 6,172,735 |
| Pages with out-links | 13,668,917 | 4,886,213 |
| Dangling pages (out-degree 0) | 16,420 | 1,286,522 |
| Pages without in-links | 5,380,306 | 2,553,208 |
| Nantes (67453) out / in degree | 585 / 2,769 | 53 / 293 |
| Parquet size | links 1.21 GB (65 files), titles 0.31 GB | 136 MB |
| Runtime | 612 s, of which 444 s is the single-task gz read | 35 s |

Exact commands, run from the worktree root in Git Bash:

```bash
MSYS_NO_PATHCONV=1 docker run --rm -u root \
  -v "$PWD":/work -v D:/Codebase/PageRank_data:/data -w /work -e PYTHONPATH=/work \
  pagerank-spark:3.5 /opt/spark/bin/spark-submit --master 'local[*]' \
  --driver-memory 10g --conf spark.local.dir=/tmp/spark \
  /work/src/prepare_data.py convert --partitions 64
# same container command, then:
#   ... --driver-memory 8g ... /work/src/prepare_data.py sample --fraction 0.1 --seed 42 --partitions 16
```

`spark.local.dir` points at container-local disk because shuffle spill on
the Windows bind mount (`/data`) is slow. With the Docker VM at 8 GB, use a
driver of 5g instead.

Observations:

- **Ids are clean.** No row was malformed and the dump has no duplicate
  edges, so deduplication is a no-op on 2018.
- **Titles:** 132 ids carry two titles. They are upper/lower-case variants of
  single Unicode letters (`Ꝗ`/`ꝗ`, `Ⅱ`/`ⅱ`), and the smallest one is kept.
  16,147 titles contain `"`.
- **Pages that look like redirects:** 5.38 M of the N pages have no in-link.
  About 5.14 M of those have exactly one out-link, and their titles look like
  redirects (for example `BaltimoreRavens`, `Anastasius III`,
  `Government of Bouvet Island`). This is evidence, not something we have
  verified against a redirect list. The assignment defines N as the distinct
  pages that are a source or target, so these pages stay in N, which they
  make up about 38 % of. Each one receives teleport mass `(1-d)/N` and
  passes it on to its single target.
- **Few dangling pages.** Only 16,420 pages have no out-link. In the 10 %
  edge sample, most pages lose all their out-edges, so the dangling share is
  much higher there (1.29 M of 6.18 M).
