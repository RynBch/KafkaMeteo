"""configuration et fonctions partagees par les producteurs et consommateurs."""

import hashlib
import json
import math
import os
import re
import unicodedata
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
RESULTS = ROOT / "results"
RESULTS.mkdir(exist_ok=True)
BROKER = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
HDFS_URL = os.getenv("HDFS_URL", "http://namenode:9870")
HDFS_ROOT = os.getenv("HDFS_ROOT", "/hdfs-data")


def now():
    # tous les messages sont dates en utc pour comparer les flux et les archives
    return datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")


def stable_id(*parts):
    # un identifiant stable permet de reconnaitre une mesure rejouee
    return hashlib.sha256("|".join(map(str, parts)).encode("utf-8")).hexdigest()


def path_part(value):
    # on retire les caracteres qui pourraient creer un autre chemin hdfs
    value = unicodedata.normalize("NFKD", str(value)).encode("ascii", "ignore").decode()
    value = re.sub(r"[^A-Za-z0-9_-]+", "_", value).strip("_")
    if not value:
        raise ValueError("Nom de ville ou pays vide")
    return value


def json_text(value):
    # les valeurs non finies sont refusees au lieu de produire un json invalide
    return json.dumps(value, ensure_ascii=False, allow_nan=False, separators=(",", ":"))


def get_json(url, params):
    import requests
    from requests.adapters import HTTPAdapter
    from urllib3.util.retry import Retry

    # les erreurs temporaires et les limites de debit sont retentees avec attente
    session = requests.Session()
    retry = Retry(total=3, backoff_factor=1, status_forcelist=[429, 500, 502, 503, 504])
    session.mount("https://", HTTPAdapter(max_retries=retry))
    response = session.get(url, params=params, timeout=(10, 90))
    response.raise_for_status()
    return response.json()


def location(city, country):
    # le pays peut etre son code iso ou son nom retourne par le geocodeur
    params = {"name": city, "count": 100, "language": "fr", "format": "json"}
    if len(country) == 2:
        params["countryCode"] = country.upper()
    results = get_json("https://geocoding-api.open-meteo.com/v1/search", params).get("results", [])
    candidates = [r for r in results if country.casefold() in (
        r.get("country", "").casefold(), r.get("country_code", "").casefold())]
    if not candidates:
        raise ValueError("Ville introuvable dans le pays demande : " + city + ", " + country)
    # la population departage les villes homonymes du meme pays
    found = max(candidates, key=lambda r: r.get("population", 0))
    return {"city": found["name"], "country": found["country"],
            "country_code": found["country_code"], "latitude": found["latitude"],
            "longitude": found["longitude"]}


def observation(loc, timestamp, values, source="open-meteo", is_test=False):
    # le format plat est commun aux mesures courantes et aux donnees horaires
    stamp = timestamp if timestamp.endswith("Z") else timestamp + "Z"
    return {**loc, "event_id": stable_id(loc["country"], loc["city"], stamp, source),
            "event_time": stamp, "ingested_at": now(), "source": source, "is_test": is_test,
            "temperature": values.get("temperature_2m"), "windspeed": values.get("wind_speed_10m"),
            "wind_gusts": values.get("wind_gusts_10m"), "precipitation": values.get("precipitation"),
            "weather_code": values.get("weather_code"), "temperature_unit": "celsius",
            "windspeed_unit": "m/s"}


def alert_level(value, low, high):
    # les deux bornes appartiennent au niveau intermediaire
    if value is None or not math.isfinite(value):
        return None
    return "level_0" if value < low else "level_1" if value <= high else "level_2"


def producer():
    from kafka import KafkaProducer

    # la cle regroupe les mesures dune ville dans la meme partition
    return KafkaProducer(bootstrap_servers=BROKER, acks="all", retries=5,
                         compression_type="gzip", linger_ms=20,
                         key_serializer=lambda v: v.encode("utf-8"),
                         value_serializer=lambda v: json_text(v).encode("utf-8"))


def send(client, topic, record):
    return client.send(topic, key=record.get("country", "") + "|" + record.get("city", ""), value=record)


def hdfs():
    from hdfs import InsecureClient
    return InsecureClient(HDFS_URL, user="root", timeout=60)


def read_hdfs_json(path):
    client = hdfs()
    if not client.status(path, strict=False):
        return []
    with client.read(path, encoding="utf-8") as reader:
        return [json.loads(line) for line in reader if line.strip()]


def write_hdfs_json(path, records):
    # un fichier contient un document json par ligne et reste lisible par spark
    client = hdfs()
    client.makedirs(path.rsplit("/", 1)[0])
    with client.write(path, overwrite=True, encoding="utf-8") as writer:
        for record in records:
            writer.write(json_text(record) + "\n")


def city_path(country, city, base=HDFS_ROOT):
    return base + "/" + path_part(country) + "/" + path_part(city)


def save_result(name, value):
    (RESULTS / name).write_text(json.dumps(value, ensure_ascii=False, allow_nan=False, indent=2) + "\n", encoding="utf-8")
