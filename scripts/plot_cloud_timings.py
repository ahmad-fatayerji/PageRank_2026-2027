"""Chart of the Dataproc 2/4/6-worker timings for README §5.1.

    python scripts/plot_cloud_timings.py            # -> results/cloud/timings_{light,dark}.svg

Reads the `_full_` rows of results/cloud/timings.csv (one PR and one PPR job per config, each
with its own preparation). Three panels, each on its own scale: preparation, mean iteration
and job total (preparation + init + 20 iterations). Runs outside Spark (matplotlib only).
"""
from __future__ import annotations

import csv
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402

ROOT = Path(__file__).resolve().parents[1]
CSV = ROOT / "results" / "cloud" / "timings.csv"
OUT = ROOT / "results" / "cloud"

THEMES = {  # dataviz reference palette: slot 1 blue, slot 2 orange; ink, grid, baseline
    "light": dict(surface="#ffffff", ink="#191919", ink2="#666666", grid="#e7e7e7",
                  axis="#c2c2c2", series={"pr": "#257de0", "ppr": "#f47230"}),
    "dark": dict(surface="#191919", ink="#efefef", ink2="#9c9c9c", grid="#303030",
                 axis="#474747", series={"pr": "#338ced", "ppr": "#e76624"}),
}
MODES = [("pr", "PageRank"), ("ppr", "Personalized PageRank (Nantes)")]
PANELS = [("prep_s", "Data preparation"), ("iter_mean_s", "Mean time per iteration"),
          ("total_s", "Job total (prep + 20 iterations)")]


def load() -> dict[tuple[int, str], dict[str, float]]:
    rows = {}
    with CSV.open(encoding="utf-8") as fh:
        for r in csv.DictReader(fh):
            if "_full_" not in r["label"]:
                continue
            rows[(int(r["nodes"]), r["mode"])] = {k: float(r[k]) for k, _ in PANELS}
    return rows


def plot(theme: str, rows) -> Path:
    t = THEMES[theme]
    workers = sorted({w for w, _ in rows})
    plt.rcParams.update({"font.family": "DejaVu Sans", "font.size": 10, "svg.fonttype": "none"})
    fig, axes = plt.subplots(1, 3, figsize=(12, 4.2), facecolor=t["surface"])
    width = 0.36
    for ax, (key, title) in zip(axes, PANELS):
        ax.set_facecolor(t["surface"])
        top = max(rows[(w, m)][key] for w in workers for m, _ in MODES)
        for i, (mode, label) in enumerate(MODES):
            xs = [j + (i - 0.5) * (width + 0.04) for j in range(len(workers))]  # 2px-ish gap
            vals = [rows[(w, mode)][key] for w in workers]
            ax.bar(xs, vals, width=width, color=t["series"][mode], label=label, zorder=2)
            for x, v in zip(xs, vals):
                ax.text(x, v + top * 0.015, f"{v:.0f}" if key == "total_s" else f"{v:.1f}",
                        ha="center", va="bottom", fontsize=8.5, color=t["ink"], zorder=3)
        ax.set_title(title, loc="left", fontsize=11, color=t["ink"], pad=10)
        ax.set_xticks(range(len(workers)))
        ax.set_xticklabels([f"{w} workers\n{4 + 4 * w} vCPU" for w in workers], color=t["ink2"])
        ax.set_ylim(0, top * 1.15)
        ax.set_ylabel("seconds", color=t["ink2"])
        ax.tick_params(axis="y", colors=t["ink2"], length=0)
        ax.tick_params(axis="x", length=0)
        ax.grid(axis="y", color=t["grid"], linewidth=0.8, zorder=0)
        for side in ("top", "right", "left"):
            ax.spines[side].set_visible(False)
        ax.spines["bottom"].set_color(t["axis"])
    handles, labels = axes[0].get_legend_handles_labels()
    fig.legend(handles, labels, loc="upper left", bbox_to_anchor=(0.01, 1.0), ncol=2,
               frameon=False, labelcolor=t["ink2"], handlelength=1.2, handleheight=1.2)
    fig.suptitle("GCP Dataproc, full 2018 graph (163 M links), identical n2-standard-4 Ice Lake "
                 "nodes; lower is better", x=0.99, y=0.985, ha="right", fontsize=9, color=t["ink2"])
    fig.tight_layout(rect=(0, 0, 1, 0.95), w_pad=2.5)
    out = OUT / f"timings_{theme}.svg"
    fig.savefig(out, facecolor=t["surface"], metadata={"Date": None})
    plt.close(fig)
    return out


def main() -> None:
    rows = load()
    for theme in THEMES:
        print(plot(theme, rows))


if __name__ == "__main__":
    main()
