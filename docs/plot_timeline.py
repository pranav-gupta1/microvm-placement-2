"""Plot slot occupancy for the serving-only and serving + opportunistic runs.

    SIM_TIMELINE_DIR=results go test -race -run TestOpportunisticHarvestsIdleCapacityAtPeakRPS ./internal/sim/
    python3 docs/plot_timeline.py results docs/images/utilisation.png
"""

import csv
import sys

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt

SERVING = "#2f5d8a"
OPPORTUNISTIC = "#e3a33b"
CAPACITY = "#555555"


def load(path):
    with open(path) as f:
        rows = list(csv.DictReader(f))
    col = lambda k: [float(r[k]) for r in rows]
    return col("elapsed_s"), col("slots_total"), col("serving_used"), col("opportunistic_used")


def panel(ax, path, title):
    t, total, serving, opp = load(path)
    ax.stackplot(t, serving, opp, colors=[SERVING, OPPORTUNISTIC], labels=["serving", "opportunistic"], linewidth=0)
    ax.plot(t, total, color=CAPACITY, linewidth=1.4, label="slots provisioned")
    ax.set_title(title, fontsize=11, loc="left")
    ax.set_xlabel("seconds into run")
    ax.spines[["top", "right"]].set_visible(False)
    ax.grid(axis="y", color="#dddddd", linewidth=0.6)
    ax.set_axisbelow(True)
    ax.set_xlim(0, max(t))


def main(src, out):
    fig, axes = plt.subplots(1, 2, figsize=(11, 3.8), sharey=True)
    panel(axes[0], f"{src}/serving-only.csv", "Serving only: 30.7% of host time idle")
    panel(axes[1], f"{src}/with-opportunistic.csv", "With opportunistic tier: 2.2% idle")
    axes[0].set_ylabel("microVM slots")
    handles, labels = axes[0].get_legend_handles_labels()
    fig.legend(handles, labels, loc="upper right", ncol=3, frameon=False, fontsize=9)
    fig.suptitle("1000 rps double ramp: same fleet, same serving result, spare slots put to work", fontsize=12, x=0.01, ha="left")
    fig.tight_layout()
    fig.savefig(out, dpi=150)


if __name__ == "__main__":
    main(sys.argv[1], sys.argv[2])
