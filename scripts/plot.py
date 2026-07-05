#!/usr/bin/env python3
import csv
import sys
from pathlib import Path

try:
    import matplotlib.pyplot as plt
except ImportError as error:
    raise SystemExit("matplotlib is required: python3 -m pip install matplotlib") from error


def read_results(path: Path):
    with path.open(encoding="utf-8") as handle:
        return [
            {
                "offered_rps": int(row["offered_rps"]),
                "p50_ms": float(row["p50_ms"]),
                "p99_ms": float(row["p99_ms"]),
                "p999_ms": float(row["p999_ms"]),
                "rejection_rate": float(row["rejection_rate"]),
            }
            for row in csv.DictReader(handle)
        ]


def main():
    if len(sys.argv) != 3:
        raise SystemExit("usage: plot.py INPUT.csv OUTPUT.png")

    input_path = Path(sys.argv[1])
    output_path = Path(sys.argv[2])
    rows = read_results(input_path)
    if not rows:
        raise SystemExit(f"no benchmark rows in {input_path}")

    offered = [row["offered_rps"] for row in rows]
    rejection = [row["rejection_rate"] * 100 for row in rows]

    plt.style.use("seaborn-v0_8-whitegrid")
    figure, latency_axis = plt.subplots(figsize=(10, 5.8))
    rejection_axis = latency_axis.twinx()

    latency_axis.plot(offered, [row["p50_ms"] for row in rows], "o-", label="p50")
    latency_axis.plot(offered, [row["p99_ms"] for row in rows], "s-", label="p99", linewidth=2.4)
    latency_axis.plot(offered, [row["p999_ms"] for row in rows], "^-", label="p999")
    rejection_axis.plot(offered, rejection, "D--", color="#b42318", label="Rejected")

    knee = next((row["offered_rps"] for row in rows if row["rejection_rate"] >= 0.01), None)
    if knee is not None:
        latency_axis.axvline(knee, color="#667085", linestyle=":", linewidth=1.4)
        latency_axis.annotate(
            f"capacity knee ~{knee} RPS",
            xy=(knee, latency_axis.get_ylim()[1] * 0.92),
            xytext=(8, 0),
            textcoords="offset points",
            color="#475467",
        )

    latency_axis.set_title("Streamgate load curve")
    latency_axis.set_xlabel("Offered load (requests/second)")
    latency_axis.set_ylabel("Accepted request latency (ms)")
    rejection_axis.set_ylabel("Rejected requests (%)", color="#b42318")
    rejection_axis.set_ylim(0, 100)

    latency_lines, latency_labels = latency_axis.get_legend_handles_labels()
    rejection_lines, rejection_labels = rejection_axis.get_legend_handles_labels()
    latency_axis.legend(
        latency_lines + rejection_lines,
        latency_labels + rejection_labels,
        loc="upper left",
        frameon=True,
    )

    figure.tight_layout()
    output_path.parent.mkdir(parents=True, exist_ok=True)
    figure.savefig(output_path, dpi=180)


if __name__ == "__main__":
    main()
