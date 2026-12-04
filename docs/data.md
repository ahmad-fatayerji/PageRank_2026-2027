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

- **`quote=""`** (together with `sep="\t"` and `header=True`): titles contain
  `"`, as in `"Weird Al" Yankovic`. With the default quote character, a stray
  `"` would swallow tabs and newlines until the next quote.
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

- **What it samples:** a Bernoulli **edge** sample
  (`DataFrame.sample(False, 0.1, seed)`) of `links/`. It never reads the
  `.gz`.
- **Nantes check:** the sample must contain Nantes (67453) **with out-degree
  > 0**. Otherwise PPR from Nantes degenerates, since all the mass sits on
  Nantes and its dangling mass flows back to it.
- **Retries:** if seed 42 fails, the job tries 43, 44 and so on, up to
  `--max-retries`, and fails loudly if no seed works. The seed it actually
  used is stored as `seed_used`, and the final output is asserted again
  after it is written.
- **Reproducibility:** the sample is deterministic for a given seed and a
  given `links/` file layout, because Spark seeds each input partition.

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
