"""serveur local du tableau de bord meteo et de son api de lecture."""

import argparse
import json
import sys
from collections import Counter
from http.server import SimpleHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import urlparse

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from meteo.common import RESULTS, city_path, now, read_hdfs_json

WEB = Path(__file__).resolve().parent


def result(name, default):
    path = RESULTS / name
    return json.loads(path.read_text(encoding="utf-8")) if path.exists() else default


def dashboard_data():
    # les series historiques viennent des agregats spark et les logs courants sont relus dans hdfs
    profiles = result("profiles.json", [])
    sample = result("current_sample.json", {})
    cities = {(p["country"], p["city"]) for p in profiles}
    if sample:
        cities.add((sample["country"], sample["city"]))
    logs, anomalies, windows, errors = [], [], [], []
    for country, city in sorted(cities):
        root = city_path(country, city)
        try:
            logs.extend(read_hdfs_json(root + "/alerts.json"))
            windows.extend(read_hdfs_json(root + "/aggregates/aggregates.json"))
            # on liste les annees et mois existants pour ne pas supposer la date du flux
            from meteo.common import hdfs
            client = hdfs()
            path = root + "/anomalies"
            if client.status(path, strict=False):
                for year in client.list(path):
                    for month in client.list(path + "/" + year):
                        anomalies.extend(read_hdfs_json(path + "/" + year + "/" + month + "/anomalies.json"))
        except Exception as error:
            errors.append(type(error).__name__ + ": " + str(error))
    levels = Counter()
    weather = Counter()
    for row in logs:
        for kind in ("wind", "heat"):
            levels[(kind, row.get(kind + "_alert_level", "unknown"))] += 1
        weather[(row["country"], row.get("weather_code"))] += 1
    frequent = []
    for country in sorted({k[0] for k in weather}):
        choices = [(count, code) for (c, code), count in weather.items() if c == country and code is not None]
        if choices:
            count, code = max(choices, key=lambda x: (x[0], -x[1]))
            frequent.append({"country": country, "weather_code": code, "count": count})
    return {"updated_at": now(), "live_source": "HDFS alerts.json", "errors": errors,
            "cities": [{"country": c, "city": v} for c, v in sorted(cities)],
            "logs": sorted(logs, key=lambda r: r["event_time"])[-1000:],
            "anomalies": sorted(anomalies, key=lambda r: r["event_time"])[-300:],
            "aggregates": windows[-500:], "profiles": profiles,
            "daily": result("historical_daily.json", []), "records": result("records.json", []),
            "history": result("batch_summary.json", {}), "checks": result("integration_report.json", {}),
            "alert_levels": [{"type": k[0], "level": k[1], "count": v} for k, v in levels.items()],
            "frequent_weather_codes": frequent, "historical_weather_codes": result("weather_codes.json", [])}


class Handler(SimpleHTTPRequestHandler):
    def __init__(self, *args, **kwargs):
        super().__init__(*args, directory=str(WEB), **kwargs)

    def do_GET(self):
        if urlparse(self.path).path == "/api/dashboard":
            try:
                payload = json.dumps(dashboard_data(), ensure_ascii=False, allow_nan=False).encode("utf-8")
                self.send_response(200)
            except Exception as error:
                payload = json.dumps({"error": str(error)}).encode("utf-8")
                self.send_response(503)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Cache-Control", "no-store")
            self.send_header("Content-Length", str(len(payload)))
            self.end_headers()
            self.wfile.write(payload)
        else:
            super().do_GET()


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--port", type=int, default=8050)
    args = parser.parse_args()
    print("Dashboard disponible sur le port", args.port, flush=True)
    ThreadingHTTPServer(("0.0.0.0", args.port), Handler).serve_forever()
