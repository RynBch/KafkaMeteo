"""telechargement de dix annees horaires et publication dans kafka."""

import argparse
import json
from datetime import date

from .common import ROOT, get_json, location, observation, producer, save_result, send

VARIABLES = ["temperature_2m", "wind_speed_10m", "wind_gusts_10m", "precipitation", "weather_code"]


def download(city, country, start, end, topic="weather_history_raw"):
    if end < start:
        raise ValueError("La fin doit suivre le debut")
    loc = location(city, country)
    client = producer()
    total = 0
    files = []
    try:
        for year in range(start, end + 1):
            # le cache brut permet de relancer sans rappeler le fournisseur
            folder = ROOT / "cache" / loc["country_code"] / loc["city"]
            folder.mkdir(parents=True, exist_ok=True)
            path = folder / (str(year) + ".json")
            if path.exists():
                raw = json.loads(path.read_text(encoding="utf-8"))
            else:
                raw = get_json("https://archive-api.open-meteo.com/v1/archive", {
                    "latitude": loc["latitude"], "longitude": loc["longitude"],
                    "start_date": str(year) + "-01-01", "end_date": str(year) + "-12-31",
                    "hourly": ",".join(VARIABLES), "timezone": "UTC",
                    "wind_speed_unit": "ms", "temperature_unit": "celsius", "models": "era5"})
                path.write_text(json.dumps(raw, ensure_ascii=False), encoding="utf-8")
            hourly = raw["hourly"]
            expected = (date(year + 1, 1, 1) - date(year, 1, 1)).days * 24
            if len(hourly["time"]) != expected or any(len(hourly[v]) != expected for v in VARIABLES):
                raise ValueError("Annee incomplete : " + str(year))
            # une mesure horaire par message evite la limite de taille dun message kafka
            for i, stamp in enumerate(hourly["time"]):
                values = {v: hourly[v][i] for v in VARIABLES}
                record = observation(loc, stamp, values, source="open-meteo-era5")
                record["raw"] = values
                send(client, topic, record)
                total += 1
            client.flush(timeout=120)
            files.append(str(path.relative_to(ROOT)))
            print("Historique envoye :", year, expected, "mesures", flush=True)
    finally:
        client.close()
    result = {"location": loc, "start_year": start, "end_year": end, "hours": total,
              "source": "Open-Meteo archive ERA5", "raw_files": files}
    save_result("history_download.json", result)
    return result


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--city", required=True)
    parser.add_argument("--country", required=True)
    parser.add_argument("--start-year", type=int, default=date.today().year - 10)
    parser.add_argument("--end-year", type=int, default=date.today().year - 1)
    parser.add_argument("--topic", default="weather_history_raw")
    args = parser.parse_args()
    if args.end_year >= date.today().year:
        parser.error("Utiliser uniquement des annees civiles completes")
    download(args.city, args.country, args.start_year, args.end_year, args.topic)


if __name__ == "__main__":
    main()
