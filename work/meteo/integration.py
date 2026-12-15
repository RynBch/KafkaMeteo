"""scenarios controles isoles du flux de vraies mesures."""

import argparse
import json

from .common import RESULTS, observation, producer, read_hdfs_json, save_result, send
from .kafka_tools import init_topics, snapshot


def fixtures():
    profiles = json.loads((RESULTS / "profiles.json").read_text(encoding="utf-8"))
    profile = next(p for p in profiles if p["city"] == "Paris" and p["month"] == 7)
    sample = json.loads((RESULTS / "current_sample.json").read_text(encoding="utf-8"))
    loc = {k: sample[k] for k in ("city", "country", "country_code", "latitude", "longitude")}
    cases = [("below", 24.9, 9.9), ("lower", 25.0, 10.0), ("upper", 35.0, 20.0),
             ("above", 35.1, 20.1), ("kmh_fahrenheit", 77.0, 36.0),
             ("normal", profile["temp_mean"], profile["wind_mean"]),
             ("heat_wave", profile["temp_mean"] + 10, profile["wind_mean"]),
             ("wind_spike", profile["temp_mean"], profile["wind_mean"] + 3 * profile["wind_std"])]
    cases.extend(("frequency_" + str(i), 36.0, 21.0) for i in range(12))
    records = []
    for name, temperature, wind in cases:
        # les scenarios sont explicitement etiquetes et ne vont pas dans les topics de production
        record = observation(loc, "2025-07-14T12:00:00Z", {"temperature_2m": temperature,
            "wind_speed_10m": wind, "wind_gusts_10m": wind, "weather_code": 0, "precipitation": 0.0},
            source="test_fixture_" + name, is_test=True)
        if name == "kmh_fahrenheit":
            record.update({"temperature_unit": "fahrenheit", "windspeed_unit": "km/h"})
        records.append(record)
    return records


def seed():
    init_topics("weather_test")
    records = fixtures()
    client = producer()
    for row in records + [records[0]]:
        send(client, "weather_test_stream", row)
    send(client, "weather_test_stream", {"msg": "Hello Kafka"})
    invalid = dict(records[0], event_id="invalid-unit", windspeed_unit="unknown")
    send(client, "weather_test_stream", invalid)
    client.flush(timeout=60)
    client.close()
    save_result("test_fixtures.json", records)
    print("Scenarios controles envoyes :", len(records))


def verify():
    fixtures_by_id = {r["event_id"]: r for r in fixtures()}
    transformed = snapshot("weather_test_transformed")
    by_name = {r["source"].replace("test_fixture_", ""): r for r in transformed}
    checks = {}
    checks["messages_valides_et_deduplication"] = len(transformed) == len(fixtures_by_id)
    checks["bornes_vent"] = [by_name[k]["wind_alert_level"] for k in ("below", "lower", "upper", "above")] == ["level_0", "level_1", "level_1", "level_2"]
    checks["bornes_chaleur"] = [by_name[k]["heat_alert_level"] for k in ("below", "lower", "upper", "above")] == ["level_0", "level_1", "level_1", "level_2"]
    converted = by_name["kmh_fahrenheit"]
    checks["conversion_kmh_et_fahrenheit"] = abs(converted["windspeed"] - 10) < 1e-8 and abs(converted["temperature"] - 25) < 1e-8
    checks["messages_invalides_isoles"] = len({r["event_id"] for r in snapshot("weather_test_invalid")}) == 2
    windows = list({r["event_id"]: r for r in snapshot("weather_test_aggregates")}.values())
    checks["fenetres_glissantes"] = len(windows) == 5 and all(r["measurements"] == len(fixtures_by_id) for r in windows)
    expected_mean = sum(25 if r["source"].endswith("kmh_fahrenheit") else r["temperature"] for r in fixtures_by_id.values()) / len(fixtures_by_id)
    checks["moyenne_temperature"] = all(abs(r["temp_mean"] - expected_mean) < 1e-8 for r in windows)
    anomalies = snapshot("weather_test_anomalies")
    # lid du resultat contient la variable mais les valeurs permettent aussi de verifier le cas connu
    checks["anomalie_chaleur_detectee"] = any(r.get("variable") == "temperature" and abs(r["observed_value"] - by_name["heat_wave"]["temperature"]) < 1e-8 for r in anomalies)
    checks["anomalie_vent_detectee"] = any(r.get("variable") == "windspeed" and abs(r["observed_value"] - by_name["wind_spike"]["windspeed"]) < 1e-8 for r in anomalies)
    checks["frequence_alertes_detectee"] = any(r.get("variable", "").endswith("_alert_frequency") for r in anomalies)
    hdfs_rows = read_hdfs_json("/tests-data/France/Paris/alerts.json")
    checks["sauvegarde_hdfs_sans_doublon"] = len(hdfs_rows) == len(fixtures_by_id)
    profiles = json.loads((RESULTS / "profiles.json").read_text(encoding="utf-8"))
    checks["douze_profils_complets_valides"] = len(profiles) == 12 and all(p["is_valid"] for p in profiles)
    summary = json.loads((RESULTS / "batch_summary.json").read_text(encoding="utf-8"))
    checks["dix_annees_et_annees_bissextiles"] = summary["raw_hours"] == 87672 and summary["days"] == 3653
    normal = by_name["normal"]
    checks["mesure_normale_non_signalee"] = not any(r.get("variable") in ("temperature", "windspeed")
        and abs(r["observed_value"] - normal[r["variable"]]) < 1e-8 for r in anomalies)
    report = {"checks": checks, "passed": all(checks.values()), "fixture_messages": len(fixtures_by_id),
              "transformed_messages": len(transformed), "windows": len(windows), "anomalies": len(anomalies),
              "test_topics_prefix": "weather_test", "test_hdfs_root": "/tests-data"}
    save_result("integration_report.json", report)
    for name, passed in checks.items():
        print(name, ":", "ok" if passed else "echec")
    if not report["passed"]:
        raise AssertionError("Un controle de la chaine a echoue")
    return report


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("action", choices=["seed", "verify"])
    args = parser.parse_args()
    seed() if args.action == "seed" else verify()
