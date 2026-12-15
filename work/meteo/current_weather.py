"""producteur de meteo courante par coordonnees ou par ville et pays."""

import argparse
import time

from .common import get_json, location, observation, producer, save_result, send


def fetch(loc):
    # demander les metres par seconde evite de comparer des km par heure aux seuils du sujet
    raw = get_json("https://api.open-meteo.com/v1/forecast", {
        "latitude": loc["latitude"], "longitude": loc["longitude"], "timezone": "UTC",
        "wind_speed_unit": "ms", "temperature_unit": "celsius",
        "current": "temperature_2m,wind_speed_10m,wind_gusts_10m,precipitation,weather_code"})
    record = observation(loc, raw["current"]["time"], raw["current"])
    # la reponse brute est conservee pour pouvoir verifier les valeurs et les unites
    record["raw"] = raw
    return record


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--city")
    parser.add_argument("--country")
    parser.add_argument("--latitude", type=float)
    parser.add_argument("--longitude", type=float)
    parser.add_argument("--interval", type=float, default=60)
    parser.add_argument("--count", type=int, default=0)
    parser.add_argument("--topic", default="weather_stream")
    args = parser.parse_args()
    if args.latitude is not None and args.longitude is not None:
        if not (-90 <= args.latitude <= 90 and -180 <= args.longitude <= 180):
            parser.error("Coordonnees invalides")
        loc = {"city": args.city or "Coordonnees", "country": args.country or "Non_precise",
               "country_code": "", "latitude": args.latitude, "longitude": args.longitude}
    elif args.city and args.country:
        loc = location(args.city, args.country)
    else:
        parser.error("Fournir ville et pays, ou latitude et longitude")
    if args.interval <= 0 or args.count < 0:
        parser.error("Intervalle positif et nombre de mesures positif ou nul attendus")
    client = producer()
    count = 0
    try:
        while not args.count or count < args.count:
            record = fetch(loc)
            send(client, args.topic, record).get(timeout=30)
            save_result("current_sample.json", record)
            print("Mesure envoyee :", record["city"], record["event_time"], flush=True)
            count += 1
            if not args.count or count < args.count:
                time.sleep(args.interval)
    except KeyboardInterrupt:
        print("Producteur arrete")
    finally:
        client.close()


if __name__ == "__main__":
    main()
