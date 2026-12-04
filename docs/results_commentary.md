# Results on the full 2018 graph: draft commentary

Draft for the README "Results" sections. All numbers come from the local full run
[`results/local_full/`](../results/local_full/) (run `20261204-130642-1ba5e7`):

- **Graph:** `/data/parquet/links`, with N = 13,685,337 pages and 163,380,007 links.
- **Iterations:** 20 for PR and 20 for PPR from Nantes (67453), with d = 0.85.
- **Setup:** n = 128 partitions, on the local Docker standalone cluster (2 workers × 6 cores / 6 GB, 5 GB executors).

This is a **development run**, not part of the 2/4/6-node comparison (see "Timings" below).

## Checks

| | PR | PPR |
|---|---:|---:|
| max \|1 − Σr\| over the 20 iterations (`iterations_*.csv`) | 1.80e-12 | 7.11e-15 |
| Exchange operators in the plan of iteration 2 (`plan_iteration_*.txt`) | 1, `hashpartitioning(dst, 128)` | 1, `hashpartitioning(dst, 128)` |
| partitioning of links / nodes after iteration 20 | `hashpartitioning(src, 128)` / `hashpartitioning(id, 128)` | same |

Σr stays within 1e-9 of 1 at every iteration, as rule 5 requires; the largest
error is about 1e-12. The dangling mass D is small on the full graph, between
4.5e-4 and 1.2e-3: only 16,420 pages have no out-link.

## The center of Wikipedia (top 20 PR)

**United States** is the center by a wide margin. Its PR is 1.41e-3, about
19,400 times the average page (PR × N). That is more than twice the second
page, **World War II** (8,965 × average).

The rest of the top 20 is made of three kinds of pages:

- countries: United Kingdom, Germany, India, Canada, China, Australia, Italy, Japan, Russia and England;
- cities: New York City and London;
- a few "infrastructure" pages that a huge number of articles cite or link from
  templates and infoboxes:
  - The New York Times (a citation source);
  - Association football;
  - List of sovereign states;
  - Race and ethnicity in the United States Census (linked from the infobox of
    every US place article);
  - Animal (from taxoboxes);
  - Catholic Church.

So the random surfer concentrates on pages that **templates and citations**
link en masse. This is less about "importance" in an editorial sense than about
the link structure of geography, biography and taxonomy articles.

## PPR from Nantes (top 20 PPR)

- **Nantes itself holds 15.2 %** of the PPR mass. It receives the full
  restart mass (1 − d) = 0.15 at every step, plus whatever walks come back
  to it.
- **The next ranks are French administrative hubs** that Nantes links to and
  that are themselves heavily linked: Departments of France, Communes of France,
  Paris, Loire-Atlantique, Loire, Brittany, Pays de la Loire, Communes of the
  Loire-Atlantique department, Prefectures in France, Nantes Metropolis and Marseille.
- **Globally central pages are mixed in:** World War II, United States,
  Germany, United Kingdom, Italy, Latin, French Revolution and Spain.
  Two to five hops from Nantes, the walk has spread enough to reach the global
  hubs, and they collect PPR mass for the same structural reasons as in PR.

So the PPR top 20 is "Nantes + its regional/administrative context + the
global center of Wikipedia". It mixes local relevance with general popularity.

## PPR / PR (top 20 ratio): what is specific to Nantes

The ratio divides out general popularity, and the list changes completely.
After Nantes itself (ratio 14,067), every page is specific to Nantes:

- **Places and monuments:** Château des Ducs de Bretagne, Île de Nantes,
  Passage Pommeraye, Palais de la Bourse, Tour Bretagne.
- **Local institutions:** Cantons of Nantes, Johanna Rolland (the mayor),
  École de design Nantes Atlantique, the Estuaire biennale.
- **Food:** fouace.
- **History:** the Order of the Ladies of the Cord, founded by Anne of Brittany.
- **Nearby places:** Piriac-sur-Mer.
- **Culture:** the writer Paul-Louis Rossi, and Henry James's *A Little Tour in France*.

**Why many ratios are identical.** Ranks 2 to 4 (Brittany (region),
Château des Ducs de Bretagne and Ile de Nantes) share the same PPR, 2.2114e-4,
and the same PR, 2.672e-8. These values are exactly the ones for a page whose
**only in-link is Nantes**:

- PPR = d · PPR(Nantes) / deg(Nantes) = 0.85 × 0.15220 / 585 = 2.2114e-4.
- PR = (1−d)/N + d·D/N + d · PR(Nantes)/585 = 1.096e-8 + 0.004e-8 + 1.572e-8 = 2.672e-8.

The next pages have a slightly higher PR, which is consistent with one or two other
weak in-links (not checked page by page). The ratio top 20 is therefore made of **pages that are reached
almost only through the Nantes article**. Their PR sits barely above the
teleport floor (PR × N ≈ 0.4–0.6), while their PPR is about 3,000 × average.

- **Redirect-like titles.** Several of these pages have titles that look like
  redirects: Brittany (region), Ile de Nantes (without the accent, next to
  Île de Nantes at rank 12), West France and Coupes de France. As in
  [`docs/data.md`](data.md), this is a reading of the titles, not a check
  against a redirect list.
- **Compared with the 10 % sample.** The sample's ratio list (for example
  "Kindia", a Guinean town) differs from the full one. One measured reason is
  that Nantes has out-degree 53 in the sample and 585 in the full graph. Each
  page Nantes links to therefore gets an 11× smaller direct share of
  Nantes' PPR in the full graph, which reshuffles the pages fed mainly by Nantes.

## Choice of τ (from `results/local_full/ratio_sensitivity.md`)

The rule was fixed in advance: take the smallest τ on the grid {1, 10, 100, 1000}/N
whose top 20 shares at least 15 of its 20 pages with the top 20 of the next τ on the grid.
It gives **τ = 1/N = 7.31e-8**, and that τ keeps 876,341 of the 7,805,674 pages
reachable from Nantes, which hold 93.7 % of the PPR mass. The top 20 is
identical (20/20) for τ = 0, 1/N, 10/N, 100/N and 1000/N, and for 10/Nreach and top1000.

**Why τ hardly matters here.** Every page has PR ≥ (1−d)/N, so
PPR/PR ≤ PPR·N/(1−d). The 20th ratio is 5,242, so a page needs PPR > 786/N
to enter the top 20, and every τ below that gives the same list.

**When it does matter.** At τ = 10,000/N, only 13 pages pass, and the "ratio"
list degenerates into the PPR hubs: Communes of the Loire-Atlantique
department, Loire-Atlantique, Loire and so on, down to United States with a ratio of 1.

**Why keep it anyway.** We keep the explicit τ = 1/N because rule 6 requires one.
It is cheap insurance against low-PPR noise, which matters more on sparse graphs.
On the full graph, no page in any listed top 20 has PPR < 10/N, so that
noise is not visible here.

## The redirect-like pages (≈ 5.14 M, ≈ 38 % of N)

As [`docs/data.md`](data.md) notes, about 5.14 M of the 5.38 M pages without
in-links have exactly one out-link and look like redirects. The assignment's N
includes them. Their effects:

- **PR mass.** A page with no in-link has PR = (1−d)/N + d·D/N exactly, at every
  iteration. The 5.38 M no-in-link pages therefore hold
  5,380,306 × (0.15 + 0.85 × ~6.5e-4) / 13,685,337 ≈ **5.9 % of the PR mass** in
  total. A measurement from the saved ranks, summing PR over the pages without an in-link, gives 5.92 %. They pass almost
  all of it, d × their rank, on to their single targets. This acts like an extra
  teleport toward redirect targets: a page with many redirect-like pages pointing
  at it gets a small PR boost, about (1−d)/N for each one.
- **PR scale.** They inflate N by about 1.6×, so 1/N, the PR floor (1−d)/N
  and every "× N" figure are on a scale where the average page is partly a
  redirect stub. The ranking of the top pages does not depend on this scale.
- **PPR.** A page without in-links can only be reached by teleporting, and
  the PPR teleport goes to Nantes only, so these pages have PPR = 0 (Nantes
  itself has in-links). This is one reason why only 7.8 M of the 13.7 M pages are
  reachable (PPR > 0). They never enter the ratio ranking, which only
  considers pages with PPR > τ > 0.
- **Ratio top 20.** The redirect-like titles in the ratio top 20 are a different
  case: they *do* have an in-link (from Nantes), so they are not part of the
  5.14 M. They suggest that some links in the dump point at redirect
  titles, which then appear as separate pages.

## Timings (development run, not part of the 2/4/6 comparison)

| run | mode | prep (s, shared) | init (s) | mean iteration (s) | min / max iteration (s) | 20 iterations (s) |
|---|---|---:|---:|---:|---:|---:|
| local_full, 2 × 6 cores, n = 128 | PR | 76.6 | 2.3 | 28.2 | 25.1 / 38.6 | 563.4 |
| local_full, 2 × 6 cores, n = 128 | PPR | (same prep) | 2.3 | 29.0 | 24.5 / 35.2 | 579.9 |

- **Shared preparation.** Prep (read Parquet, repartition and sort, `localCheckpoint`
  of links and nodes) is shared by PR and PPR (`prep_shared=True`), so count it
  once per run.
- **Why these timings stay local.** All workers run in one Docker VM on one
  machine, so these numbers only size the cloud runs; they are not comparable
  with them.
- **Memory.** The earlier attempt (2 GB executors, n = 32) ran out of memory
  in the preparation. With 5 GB executors and n = 128, each sort partition
  holds about 1.3 M edges, and the run completed with no lost executor.
