#!/usr/bin/env python3
"""
Generate benchmark charts from results.csv.
Outputs 5 PNG files to benchmarks/figures/.
"""

import csv
import os
import matplotlib.pyplot as plt

SCRIPT_DIR = os.path.dirname(os.path.abspath(__file__))
RESULTS_CSV = os.path.join(SCRIPT_DIR, "results.csv")
FIGURES_DIR = os.path.join(SCRIPT_DIR, "figures")


def load_results() -> list[dict]:
    with open(RESULTS_CSV) as f:
        return list(csv.DictReader(f))


def safe_float(val, default=0.0):
    try:
        return float(val)
    except (ValueError, TypeError):
        return default


def plot_part_a(rows):
    """Throughput + p95 vs participants per transaction."""
    data = [r for r in rows if r["part"] == "A"]
    participants = []
    for r in data:
        extra = r.get("extraMetric", "")
        p = int(extra.split("=")[1]) if "participantsPerTx=" in extra else int(r["shardCount"])
        participants.append(p)
    throughput = [safe_float(r["throughputTxPerSec"]) for r in data]
    p95 = [safe_float(r["p95Ms"]) for r in data]

    fig, ax1 = plt.subplots(figsize=(8, 5))
    color1, color2 = "#2196F3", "#FF5722"
    x = range(len(participants))
    labels = [str(p) for p in participants]

    ax1.bar(x, throughput, width=0.4, color=color1, label="Throughput (tx/s)")
    ax1.set_xlabel("Participants per Transaction")
    ax1.set_ylabel("Throughput (tx/s)", color=color1)
    ax1.set_xticks(x)
    ax1.set_xticklabels(labels)
    ax1.tick_params(axis="y", labelcolor=color1)

    ax2 = ax1.twinx()
    ax2.plot(x, p95, "o-", color=color2, linewidth=2, label="p95 Latency (ms)")
    ax2.set_ylabel("p95 Latency (ms)", color=color2)
    ax2.tick_params(axis="y", labelcolor=color2)

    fig.suptitle("Part A: 2PC Scaling by Participants per Transaction")
    fig.legend(loc="upper center", bbox_to_anchor=(0.5, 0.92), ncol=2)
    fig.tight_layout(rect=[0, 0, 1, 0.88])
    fig.savefig(os.path.join(FIGURES_DIR, "part_a_scaling.png"), dpi=150)
    plt.close()
    print("  Saved part_a_scaling.png")


def plot_part_b(rows):
    """Abort ratio vs initial balance."""
    data = [r for r in rows if r["part"] == "B"]
    balances = []
    abort_ratios = []
    for r in data:
        extra = r.get("extraMetric", "")
        bal = int(extra.split("=")[1]) if "initialBalance=" in extra else 0
        balances.append(bal)
        abort_ratios.append(safe_float(r["abortRatio"]) * 100)

    fig, ax = plt.subplots(figsize=(8, 5))
    ax.bar([str(b) for b in balances], abort_ratios, color="#E91E63")
    ax.set_xlabel("Initial Balance")
    ax.set_ylabel("Abort Ratio (%)")
    ax.set_title("Part B: Abort Rate vs Balance Distribution")
    for i, v in enumerate(abort_ratios):
        ax.text(i, v + 0.5, f"{v:.1f}%", ha="center", fontsize=10)
    fig.tight_layout()
    fig.savefig(os.path.join(FIGURES_DIR, "part_b_abort_rate.png"), dpi=150)
    plt.close()
    print("  Saved part_b_abort_rate.png")


def plot_part_c(rows):
    """Throughput / abort ratio vs sender pool size."""
    data = [r for r in rows if r["part"] == "C"]
    pool_sizes = []
    throughputs = []
    abort_ratios = []
    for r in data:
        extra = r.get("extraMetric", "")
        ps = int(extra.split("=")[1]) if "senderPoolSize=" in extra else 0
        pool_sizes.append(ps)
        throughputs.append(safe_float(r["throughputTxPerSec"]))
        abort_ratios.append(safe_float(r["abortRatio"]) * 100)

    fig, ax1 = plt.subplots(figsize=(8, 5))
    x = range(len(pool_sizes))
    labels = [str(p) for p in pool_sizes]
    color1, color2 = "#4CAF50", "#FF9800"

    ax1.bar(x, throughputs, width=0.4, color=color1, label="Throughput (tx/s)")
    ax1.set_xlabel("Sender Pool Size")
    ax1.set_ylabel("Throughput (tx/s)", color=color1)
    ax1.set_xticks(x)
    ax1.set_xticklabels(labels)
    ax1.tick_params(axis="y", labelcolor=color1)

    ax2 = ax1.twinx()
    ax2.plot(x, abort_ratios, "o-", color=color2, linewidth=2, label="Abort Ratio (%)")
    ax2.set_ylabel("Abort Ratio (%)", color=color2)
    ax2.tick_params(axis="y", labelcolor=color2)

    fig.suptitle("Part C: Contention on Hot Account")
    fig.legend(loc="upper center", bbox_to_anchor=(0.5, 0.92), ncol=2)
    fig.tight_layout(rect=[0, 0, 1, 0.88])
    fig.savefig(os.path.join(FIGURES_DIR, "part_c_contention.png"), dpi=150)
    plt.close()
    print("  Saved part_c_contention.png")


def plot_part_d(rows):
    """2PC vs local latency histogram."""
    data = [r for r in rows if r["part"] == "D"]
    labels = []
    avgs = []
    p95s = []
    for r in data:
        labels.append(r["extraMetric"])
        avgs.append(safe_float(r["avgMs"]))
        p95s.append(safe_float(r["p95Ms"]))

    fig, ax = plt.subplots(figsize=(8, 5))
    x = range(len(labels))
    w = 0.35
    ax.bar([i - w / 2 for i in x], avgs, w, label="Avg Latency (ms)", color="#3F51B5")
    ax.bar([i + w / 2 for i in x], p95s, w, label="p95 Latency (ms)", color="#009688")
    ax.set_xticks(x)
    ax.set_xticklabels(labels)
    ax.set_ylabel("Latency (ms)")
    ax.set_title("Part D: 2PC Overhead vs Local Operation")
    ax.legend()
    for i in range(len(labels)):
        ax.text(i - w / 2, avgs[i] + 0.2, f"{avgs[i]:.1f}", ha="center", fontsize=9)
        ax.text(i + w / 2, p95s[i] + 0.2, f"{p95s[i]:.1f}", ha="center", fontsize=9)
    fig.tight_layout()
    fig.savefig(os.path.join(FIGURES_DIR, "part_d_overhead.png"), dpi=150)
    plt.close()
    print("  Saved part_d_overhead.png")


def plot_part_e(rows):
    """WAL replay time vs N."""
    data = [r for r in rows if r["part"] == "E"]
    ns = []
    replay_ms = []
    for r in data:
        ns.append(int(r["totalTx"]))
        extra = r.get("extraMetric", "")
        ms = float(extra.split("=")[1]) if "walReplayMs=" in extra else 0
        replay_ms.append(ms)

    fig, ax = plt.subplots(figsize=(8, 5))
    ax.plot(ns, replay_ms, "o-", color="#9C27B0", linewidth=2, markersize=8)
    ax.set_xlabel("Number of Transactions (N)")
    ax.set_ylabel("WAL Replay Time (ms)")
    ax.set_title("Part E: Recovery Time vs WAL Size")
    for i, (n, ms) in enumerate(zip(ns, replay_ms)):
        ax.annotate(f"{ms:.0f}ms", (n, ms), textcoords="offset points",
                    xytext=(0, 10), ha="center")
    fig.tight_layout()
    fig.savefig(os.path.join(FIGURES_DIR, "part_e_recovery.png"), dpi=150)
    plt.close()
    print("  Saved part_e_recovery.png")


def main():
    os.makedirs(FIGURES_DIR, exist_ok=True)
    rows = load_results()

    print("Generating charts...")
    plot_part_a(rows)
    plot_part_b(rows)
    plot_part_c(rows)
    plot_part_d(rows)
    plot_part_e(rows)
    print(f"All charts saved to {FIGURES_DIR}/")


if __name__ == "__main__":
    main()
