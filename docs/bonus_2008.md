# Bonus: the 2008 snapshot vs 2018

Draft for the README "Bonus: 2008 vs 2018" section.

- **2008:** [`results/bonus_2008/`](../results/bonus_2008/), run `20261204-133808-74dea5`.
- **2018:** the full-graph development run `results/local_full/`, run
  `20261204-130642-1ba5e7`. It lives on branch `feature/full-run-local`;
  see that branch's `docs/results_commentary.md`.

Both runs used the same code, d = 0.85 and 20 iterations from r = v, on the
same local Docker standalone cluster (2 workers × 6 cores / 6 GB, 5 GB executors).
The 2018 run used n = 128 partitions and the 2008 run used n = 64.

## Data

```bash
DATA_DIR=/d/Codebase/PageRank_data scripts/download_data.sh 2008      # MD5 5d9b662ba291c7ade65eeb939968928d: OK
# one-time conversion (the only read of the .gz), local[*] in Docker, driver 8g:
MSYS_NO_PATHCONV=1 docker run --rm -u root -v "$PWD":/work -v D:/Codebase/PageRank_data:/data -w /work \
  -e PYTHONPATH=/work pagerank-spark:3.5 /opt/spark/bin/spark-submit --master 'local[*]' \
  --driver-memory 8g --conf spark.local.dir=/tmp/spark /work/src/prepare_data.py convert --snapshot 2008 --partitions 64
# -> /data/parquet/2008/{links,titles,stats.json}; 168 s in total, 119 s of it the single-task gz read
```

A first attempt with `--driver-memory 10g` stopped when the Docker Desktop
engine went away mid-job ("failed to connect to the docker API"). We did not
determine why. The 8g rerun completed.

**Nantes is still id 67453 in 2008**, with title "Nantes" (`stats.json`), so
`--source` keeps its default.

| | 2008-03-01 | 2018-03-01 |
|---|---:|---:|
| Edges (no malformed rows, no duplicates) | 50,270,571 | 163,380,007 |
| N (distinct src ∪ dst) | 3,676,126 | 13,685,337 |
| Self-loops | 40,876 | 17,366 |
| Dangling pages (out-degree 0) | 204,408 (5.6 %) | 16,420 (0.1 %) |
| Pages without in-links | 1,225,551 (33 %) | 5,380,306 (39 %) |
| … of which with exactly 1 out-link ("redirect-like") | 841,696 (23 % of N) | 5,139,233 (38 % of N) |
| PR mass held by pages without in-links (measured) | 5.77 % | 5.92 % |
| Median / mean out-degree | 4 / 13.7 | 1 / 11.9 |
| Nantes out / in degree | 162 / 705 | 585 / 2,769 |
| Pages reachable from Nantes (PPR > 0) | 2,253,750 (61 %) | 7,805,674 (57 %) |
| Parquet size (links) | 0.41 GB | 1.21 GB |

- **Growth.** The graph grew 3.7× in pages and 3.3× in links in ten years.
- **Redirect-like pages.** The share of pages that look like redirects
  (no in-link, a single out-link) rose from 23 % to 38 % of N. That pulls
  the median out-degree down to 1 in 2018.
- **Dangling pages.** These were far more common in 2008 (5.6 % of N vs 0.1 %).
  The dangling mass D, which v redistributes, is therefore much larger: about
  2.3–5.6 e-2 in the first 2008 PR iterations, against 0.6–1.2 e-3 in 2018.

The degree and "no in-link" counts were computed ad hoc, from the Parquet
links and the saved ranks, with the DataFrame API (`local[8]`). They are not
part of the committed job.

## Checks (2008 run)

| | PR | PPR |
|---|---:|---:|
| max \|1 − Σr\| over the 20 iterations | 8.64e-13 | 6.44e-15 |
| Exchange operators in the plan of iteration 2 | 1, `hashpartitioning(dst, 64)` | 1, `hashpartitioning(dst, 64)` |

## The center of Wikipedia: United States in both years

| # | 2008 | PR × N | 2018 | PR × N |
|---|---|---:|---|---:|
| 1 | United States | 12,862 | United States | 19,363 |
| 2 | United Kingdom | 5,192 | World War II | 8,965 |
| 3 | **2007** | 4,757 | United Kingdom | 8,468 |
| 4 | Germany | 4,408 | Germany | 7,630 |
| 5 | **2006** | 4,348 | The New York Times | 7,216 |
| 6 | England | 4,261 | Association football | 7,200 |
| 7 | Race and ethnicity in the US Census | 4,049 | List of sovereign states | 7,169 |
| 8 | Canada | 3,943 | Race and ethnicity in the US Census | 6,845 |
| 9 | **2005** | 3,642 | India | 6,730 |
| 10 | World War II | 3,326 | Canada | 6,414 |

The full lists are in `results/bonus_2008/top20_pr.md` and `results/local_full/top20_pr.md`.

**United States is #1 in both snapshots.** It holds 0.35 % of the PR mass in
2008 and 0.14 % in 2018, as the graph got larger. Relative to the average page
(PR × N), it moved from 12,862 to 19,363 average pages. 12 of the 20 pages
(by id) are in both top 20s: mostly countries, World War II, London and the
US-Census page.

**The big difference is the year pages.** In 2008, **2007, 2006, 2005, 2004, 2003 and
2001** are all in the top 20. In 2018, the same pages rank 135,280 (2007),
113,095 (2006), 131,608 (2005), 20,310 (2004), 22,909 (2003) and 153,892 (2001).
In 2008, dates in articles were still routinely wikilinked (`[[2007]]`) for
date auto-formatting, so every article that mentioned a year linked the
year page. That convention was dropped soon after, and such links were removed
on a large scale. This is a
change in **editing conventions**, not in topic importance, and PageRank picks
it up directly.

**2018 newcomers.** The pages that entered the 2018 top 20 reflect citation and template
links added later: The New York Times (#127 in 2008), List of sovereign states
(#16,878), Catholic Church (#2,164) and Association football (#29).

## Nantes' neighbourhood

**Nantes itself.** Its PR rank rose from 9,434 (2008, PR × N = 36) to 6,209
(2018, PR × N = 148). Its in-degree grew 3.9× (705 → 2,769), slightly faster
than the graph.

### PPR

- **Same skeleton.** Ten pages (by id) are in both top 20s: Nantes, Departments of
  France, Communes of France, Paris, Loire-Atlantique, Brittany, Pays de la
  Loire, Latin, United States and Germany.
- **Nantes' own mass** went from 17.0 % (2008) to 15.2 % (2018). Nantes has
  more out-links in 2018 (585 vs 162), so the walk leaves the local
  neighbourhood faster.
- **2008 particulars.**
  - The year pages appear again: 2007, 2006, 2005 and 2004.
  - A few Nantes pages are high in the plain PPR list: Nantes Cathedral,
    Château des ducs de Bretagne and Claude Cahun. With only 162 out-links,
    every page Nantes links to gets at least d·PPR(Nantes)/162 ≈ 8.9e-4 straight
    from Nantes. That is about 60 % of the #20 PPR (1.45e-3), so a page with a
    little extra support reaches the top 20.
- **2018 particulars.** These are more administrative and global: Loire, Communes of
  the Loire-Atlantique department, Prefectures in France, Nantes
  Metropolis, Marseille, World War II, French Revolution and Spain.

### PPR / PR, τ = 1/N in both years (chosen by the same pre-fixed rule)

| # | 2008 | ratio | 2018 | ratio |
|---|---|---:|---|---:|
| 1 | Nantes | 17,194 | Nantes | 14,067 |
| 2 | Alain Barbe-Torte | 9,006 | Brittany (region) | 8,276 |
| 3 | Passage Pommeraye | 9,006 | Château des Ducs de Bretagne | 8,276 |
| 4 | Castle of the Dukes of Brittany | 9,006 | Ile de Nantes | 8,276 |
| 5 | Nantes cathedral | 9,006 | West France | 7,851 |
| 6 | Théâtre Graslin | 8,874 | Passage Pommeraye | 7,821 |
| 7 | Université de Nantes | 8,769 | Coupes de France | 7,751 |
| 8 | Chronicle of Nantes | 8,768 | Palais de la Bourse (Nantes) | 7,513 |
| 9 | Notre-Dame-des-Landes | 7,986 | Cantons of Nantes | 7,498 |
| 10 | Machines of the Isle of Nantes | 7,791 | Paul-Louis Rossi | 7,318 |
| 11 | La Roche sur Yon | 6,620 | Fouace | 7,118 |
| 12 | Lucy Schwob | 6,569 | Île de Nantes | 6,711 |
| 13 | Duchess of Brittany | 6,343 | Tour Bretagne | 6,385 |
| 14 | Jean Graton | 6,009 | Johanna Rolland | 6,230 |
| 15 | École des mines de Nantes | 5,678 | Order of the Ladies of the Cord | 6,075 |
| 16 | Préfectures in France | 5,669 | Estuaire (biennale) | 6,070 |
| 17 | Claire Bretécher | 5,303 | A Little Tour in France | 5,986 |
| 18 | Jean-Marc Ayrault | 5,291 | Timeline of Nantes | 5,738 |
| 19 | Tri Yann | 5,214 | École de design Nantes Atlantique | 5,251 |
| 20 | Nantes Atlantique Airport | 5,183 | Piriac-sur-Mer | 5,242 |

**Same mechanism.** In both years, the ratio top 20 is made of pages reached
almost only through the Nantes article. Ranks 2–5 (2008) and 2–4 (2018) have
exactly the PPR and PR of a page whose **only in-link is Nantes**:

- 2008: PPR = 0.85 × 0.16956 / 162 = 8.897e-4, and PR × N = 0.36.
- 2018: PPR = 0.85 × 0.15220 / 585 = 2.211e-4, and PR × N = 0.37.

Because Nantes had fewer out-links in 2008, each such page got 4× more PPR
(3,271/N vs 3,026/N relative to each year's N).

**Different pages.** Only Nantes and Passage Pommeraye are in both ratio top 20s.

- **Political figures.** 2008's list names the then-mayor, Jean-Marc Ayrault;
  2018's names the current mayor, Johanna Rolland.
- **2008 pages that look renamed or merged by 2018.** These ids still carry
  their 2008 titles in the 2018 titles table, but their 2018 PPR rank collapses:
  - "Castle of the Dukes of Brittany" (id 12482226) ranks 4,330,992. The
    2018 list has "Château des Ducs de Bretagne" (id 15757179, ratio #3) instead.
  - "Université de Nantes" (id 8868064) ranks 1,735,191.
  - "Lucy Schwob" (id 1249113, Claude Cahun's birth name) ranks 5,558,315.

  This is consistent with those titles having become redirects, but it is a
  reading of ranks and titles, not a check against the Wikipedia move log.
  Alain Barbe-Torte (id 825095) is absent from the 2018 graph or has PPR = 0 there.
- **Pages absent or unreachable in 2008.** 15 of 2018's ratio top 20 are absent
  from the 2008 graph or have PPR = 0 there, for example Ile de Nantes,
  Cantons of Nantes, Fouace, Johanna Rolland and Timeline of Nantes.
  The ids cannot date these pages: the 2008 graph itself contains ids up to
  56.7 M, so the dataset's ids are not creation-ordered.
- **Pages that lost rank but are still linked.** Many 2008 ratio pages are
  still linked in 2018 but have more in-links from elsewhere, so their ratio
  dropped out of the top 20: Machines of the Isle of Nantes (2018 PPR rank 105),
  Nantes Atlantique Airport (82), Notre-Dame-des-Landes (217) and Jean-Marc
  Ayrault (329).

**τ.** In both years the pre-fixed rule picks τ = 1/N. The ratio top 20 is
identical for τ ∈ {0, 1/N, 10/N, 100/N, 1000/N}. It only changes at
10,000/N, where only 1 page (2008) or 13 pages (2018) pass. The bound
PPR > ratio₂₀ × (1−d)/N gives 777/N in 2008 and 786/N in 2018
(`ratio_sensitivity.md` of each run).

## Timings (local development runs, not part of the 2/4/6-node comparison)

| run | mode | n | prep (s, shared) | init (s) | mean iteration (s) | min / max (s) | 20 iterations (s) |
|---|---|---:|---:|---:|---:|---:|---:|
| bonus_2008 | PR | 64 | 17.4 | 0.6 | 3.54 | 3.02 / 5.90 | 70.8 |
| bonus_2008 | PPR | 64 | (same prep) | 1.2 | 3.64 | 3.17 / 5.76 | 72.8 |
| local_full (2018) | PR | 128 | 76.6 | 2.3 | 28.2 | 25.1 / 38.6 | 563.4 |
| local_full (2018) | PPR | 128 | (same prep) | 2.3 | 29.0 | 24.5 / 35.2 | 579.9 |

The 2018 graph has 3.3× more links but takes about 8× longer per iteration on
the same 12 cores. We did not profile why. A plausible cause is that the
2018 working set (links and per-iteration checkpoints) does not fit in
executor memory and spills to disk, while the 2008 one fits. This is a
hypothesis, not a measurement.

```bash
SPARK_WORKER_CORES=6 SPARK_WORKER_MEMORY=6g MASTER_UI_PORT=8090 bash scripts/dev.sh up 2
docker compose exec -T spark-client /opt/spark/bin/spark-submit --master spark://spark-master:7077 \
  --driver-memory 3g --executor-memory 5g --conf spark.cleaner.periodicGC.interval=2min \
  src/main.py --input /data/parquet/2008/links --titles /data/parquet/2008/titles --mode both --iters 20 \
  --partitions 64 --run-label bonus_2008 --nodes 2 --explain --save-ranks /data/output/bonus_2008
```

With `feature/full-run-local` merged, the same submit is
`SUBMIT_OPTS="--driver-memory 3g --executor-memory 5g ..." bash scripts/dev.sh submit ...`.
