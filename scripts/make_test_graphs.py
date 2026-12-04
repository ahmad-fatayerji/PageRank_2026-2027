#!/usr/bin/env python3
"""Write small development graphs in the WikiLinkGraphs TSV format (pure Python).

Format (same as ``enwiki.wikilink_graph.<date>.csv.gz``)::

    page_id_from<TAB>page_title_from<TAB>page_id_to<TAB>page_title_to

Files written to ``$DATA_DIR/test/`` (default ``./data/test``):

* ``tiny.tsv`` / ``tiny.tsv.gz``: hand-made graph exercising every edge case
    - a title containing ``"`` (``"Weird Al" Yankovic``), encoded like the real
      dump with CSV quoting (outer quotes added, inner quotes doubled);
    - dangling nodes (no out-link): 4 (Dangling page) and 7 (Leaf);
    - a node with no in-links: 6 (Orphan source);
    - a self-loop: 5 -> 5;
    - a duplicate edge: 1 -> 2 appears twice;
    - a cycle: 1 -> 2 -> 3 -> 1;
    - Nantes (67453) with out-degree 3 and in-degree 2.
  After deduplication: 13 distinct edges, N = 8 pages, 2 dangling pages.
* ``tiny_dirty.tsv.gz``: ``tiny`` plus 3 malformed rows (non-numeric id,
  empty id, id overflowing int), written with CRLF line endings like the real
  2018 file. ``prepare_data.py`` must drop exactly 3 rows and otherwise give
  the same result as ``tiny`` (titles without a trailing ``\r``).
* ``random.tsv`` / ``random.tsv.gz``: seeded synthetic graph (default 2000
  nodes, preferential-attachment-like out-links, ~10 % dangling nodes, some
  duplicate edges and self-loops). It contains node 67453 "Nantes" with
  out-links. Its stats are written to ``random_expected.json``.

Usage: ``python scripts/make_test_graphs.py [--out DIR] [--nodes 2000] [--seed 7]``
"""

from __future__ import annotations

import argparse
import gzip
import json
import os
import random

HEADER = ("page_id_from", "page_title_from", "page_id_to", "page_title_to")
NANTES_ID = 67453

TINY_TITLES = {
    1: "Alpha",
    2: '"Weird Al" Yankovic',
    3: "Gamma",
    4: "Dangling page",
    5: "Self loop page",
    6: "Orphan source",
    7: "Leaf",
    NANTES_ID: "Nantes",
}

# (src, dst) in file order; 1 -> 2 is duplicated on purpose.
TINY_EDGES = [
    (1, 2),
    (2, 3),
    (3, 1),  # cycle 1 -> 2 -> 3 -> 1
    (1, 2),  # duplicate
    (1, 4),
    (5, 5),  # self-loop
    (5, 1),
    (6, 1),  # 6 has no in-links
    (6, NANTES_ID),
    (NANTES_ID, 2),
    (NANTES_ID, 4),
    (NANTES_ID, 7),
    (3, NANTES_ID),
    (2, 5),
]

DIRTY_ROWS = [
    ("abc", "Bad id", "1", "Alpha"),
    ("", "Empty id", "2", TINY_TITLES[2]),
    ("1", "Alpha", "99999999999", "Overflowing id"),
]


def _field(x) -> str:
    """Encode a field like the real dump: CSV-quote it if it contains ``"``."""
    x = str(x)
    return '"' + x.replace('"', '""') + '"' if '"' in x else x


def _lines(rows, eol="\n"):
    yield "\t".join(HEADER) + eol
    for r in rows:
        yield "\t".join(_field(x) for x in r) + eol


def write_tsv(path: str, rows, gz_too: bool = True) -> None:
    rows = list(rows)
    with open(path, "w", encoding="utf-8", newline="") as f:
        f.writelines(_lines(rows))
    if gz_too:
        with gzip.open(path + ".gz", "wt", encoding="utf-8", newline="") as f:
            f.writelines(_lines(rows))


def tiny_rows():
    return [(s, TINY_TITLES[s], d, TINY_TITLES[d]) for s, d in TINY_EDGES]


def random_graph(n: int, seed: int):
    """Seeded synthetic graph with skewed in-degrees and ~10 % dangling nodes."""
    rng = random.Random(seed)
    ids = rng.sample(range(10, 5_000_000), n - 1) + [NANTES_ID]
    rng.shuffle(ids)
    titles = {i: f"Page {i}" for i in ids}
    titles[NANTES_ID] = "Nantes"
    # one synthetic title with a double quote, as in the real data
    titles[ids[0] if ids[0] != NANTES_ID else ids[1]] = '"Quoted" page'

    weights = [1.0 / (k + 1) ** 0.8 for k in range(n)]  # Zipf-like popularity
    edges = []
    for i in ids:
        if i != NANTES_ID and rng.random() < 0.10:
            continue  # dangling
        deg = max(1, int(rng.expovariate(1 / 8)))
        if i == NANTES_ID:
            deg = max(deg, 5)
        for d in rng.choices(ids, weights=weights, k=deg):
            edges.append((i, d))
    # a few explicit duplicates and self-loops
    edges += rng.sample(edges, 20)
    edges += [(i, i) for i in rng.sample(ids, 5)]
    rng.shuffle(edges)
    rows = [(s, titles[s], d, titles[d]) for s, d in edges]
    return rows, edges


def edge_stats(edges) -> dict:
    uniq = set(edges)
    src = {s for s, _ in uniq}
    dst = {d for _, d in uniq}
    nodes = src | dst
    return {
        "rows": len(edges),
        "edges": len(uniq),
        "duplicates_removed": len(edges) - len(uniq),
        "self_loops": sum(1 for s, d in uniq if s == d),
        "N": len(nodes),
        "dangling_pages": len(nodes - src),
        "pages_without_in_links": len(nodes - dst),
        "nantes_out_degree": sum(1 for s, _ in uniq if s == NANTES_ID),
        "nantes_in_degree": sum(1 for _, d in uniq if d == NANTES_ID),
    }


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    default_out = os.path.join(os.environ.get("DATA_DIR", "data"), "test")
    ap.add_argument("--out", default=default_out)
    ap.add_argument("--nodes", type=int, default=2000)
    ap.add_argument("--seed", type=int, default=7)
    a = ap.parse_args()
    os.makedirs(a.out, exist_ok=True)

    write_tsv(os.path.join(a.out, "tiny.tsv"), tiny_rows())
    with gzip.open(os.path.join(a.out, "tiny_dirty.tsv.gz"), "wt", encoding="utf-8", newline="") as f:
        f.writelines(_lines(tiny_rows() + DIRTY_ROWS, eol="\r\n"))
    tiny = edge_stats(TINY_EDGES)
    tiny["dirty_rows_dropped"] = len(DIRTY_ROWS)
    with open(os.path.join(a.out, "tiny_expected.json"), "w", encoding="utf-8") as f:
        json.dump(tiny, f, indent=2)

    rows, edges = random_graph(a.nodes, a.seed)
    write_tsv(os.path.join(a.out, "random.tsv"), rows)
    rnd = edge_stats(edges)
    rnd.update(seed=a.seed, nodes_requested=a.nodes)
    with open(os.path.join(a.out, "random_expected.json"), "w", encoding="utf-8") as f:
        json.dump(rnd, f, indent=2)

    print(f"wrote test graphs to {a.out}")
    print("tiny:", json.dumps(tiny))
    print("random:", json.dumps(rnd))


if __name__ == "__main__":
    main()
