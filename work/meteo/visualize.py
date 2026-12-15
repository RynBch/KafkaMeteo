"""graphiques de controle produits a partir des logs hdfs et des agregats spark."""

import sys
from pathlib import Path

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "dashboard"))
from server import dashboard_data
from .common import RESULTS, save_result


def main():
    data = dashboard_data()
    save_result("dashboard_snapshot.json", data)
    # les graphiques courants gardent un point unique si aucune autre mesure nest encore arrivee
    logs = pd.DataFrame(data["logs"])
    if not logs.empty:
        logs["event_time"] = pd.to_datetime(logs["event_time"], utc=True)
        for field, unit in [("temperature", "C"), ("windspeed", "m/s")]:
            fig, ax = plt.subplots(figsize=(10, 4))
            for name, group in logs.groupby(["country", "city"]):
                group = group.sort_values("event_time")
                ax.plot(group["event_time"], group[field], marker="o", label=", ".join(name))
            ax.set(title="Mesures courantes : " + field, xlabel="Date UTC", ylabel=unit)
            ax.legend()
            fig.autofmt_xdate()
            fig.tight_layout()
            fig.savefig(RESULTS / ("live_" + field + ".png"), dpi=140)
            plt.close(fig)
        counts = []
        for kind in ("wind", "heat"):
            for i in range(3):
                counts.append((kind + " level_" + str(i), int((logs[kind + "_alert_level"] == "level_" + str(i)).sum())))
        fig, ax = plt.subplots(figsize=(10, 4))
        ax.bar([c[0] for c in counts], [c[1] for c in counts], color=["#ccdee8", "#639eb7", "#173e56"] * 2)
        ax.set(title="Alertes dans les logs HDFS", ylabel="Mesures")
        fig.tight_layout()
        fig.savefig(RESULTS / "alert_levels.png", dpi=140)
        plt.close(fig)
    historical = pd.DataFrame(data["daily"])
    if not historical.empty:
        historical["day"] = pd.to_datetime(historical["day"])
        fig, axes = plt.subplots(2, 1, figsize=(12, 7), sharex=True)
        for name, group in historical.groupby(["country", "city"]):
            for ax, field in zip(axes, ["temperature", "windspeed"]):
                ax.plot(group["day"], group[field], linewidth=.6, label=", ".join(name))
                ax.set_ylabel("C" if field == "temperature" else "m/s")
                ax.legend()
        axes[0].set_title("Dix annees de meteo : moyennes quotidiennes")
        fig.tight_layout()
        fig.savefig(RESULTS / "historical_series.png", dpi=140)
        plt.close(fig)
    profiles = pd.DataFrame(data["profiles"])
    if not profiles.empty:
        fig, axes = plt.subplots(1, 2, figsize=(12, 4))
        for name, group in profiles.groupby(["country", "city"]):
            group = group.sort_values("month")
            axes[0].plot(group["month"], group["temp_mean"], marker="o", label=", ".join(name))
            axes[0].fill_between(group["month"].to_numpy(), group["temp_q25"].to_numpy(), group["temp_q75"].to_numpy(), alpha=.15)
            axes[1].plot(group["month"], 100 * group["heat_alert_probability"], label="Chaleur")
            axes[1].plot(group["month"], 100 * group["wind_alert_probability"], label="Vent")
        axes[0].set(title="Profil saisonnier et quantiles 25 a 75", xlabel="Mois", ylabel="Temperature C")
        axes[1].set(title="Probabilite historique dalerte", xlabel="Mois", ylabel="Pour cent")
        for ax in axes:
            ax.set_xticks(range(1, 13))
            ax.legend()
        fig.tight_layout()
        fig.savefig(RESULTS / "seasonal_profiles.png", dpi=140)
        plt.close(fig)
    print("Graphiques sauvegardes dans", RESULTS)


if __name__ == "__main__":
    main()
