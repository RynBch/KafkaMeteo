"""lancement continu du producteur et des traitements de la pipeline."""

import argparse
import signal
import subprocess
import sys

from pyspark.sql import functions as F

from .anomalies import frequency_anomalies, load_profiles, point_anomalies
from .spark_common import aggregates, normalize, parse_messages, read_stream, session, start_stream, valid_condition, with_alerts


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--city", default="Paris")
    parser.add_argument("--country", default="FR")
    parser.add_argument("--interval", type=int, default=60)
    args = parser.parse_args()
    children = []
    queries = []
    spark = session("meteo-pipeline-continue")
    try:
        profiles = load_profiles(spark)
        raw = normalize(parse_messages(read_stream(spark, "weather_stream")))
        valid = with_alerts(raw.filter(valid_condition())).withWatermark("event_time", "10 minutes").dropDuplicates(["event_id"])
        queries.append(start_stream(valid, "weather_transformed", "weather-transform-v2"))
        source = parse_messages(read_stream(spark, "weather_transformed")).withColumn("event_time", F.to_timestamp("event_time"))
        queries.append(start_stream(aggregates(source), "weather_aggregates", "weather-aggregate", output_mode="update"))
        queries.append(start_stream(point_anomalies(source, profiles), "weather_anomalies", "weather-anomalies-point"))
        queries.append(start_stream(frequency_anomalies(source, profiles), "weather_anomalies", "weather-anomalies-frequency", output_mode="update"))
        # les consommateurs hdfs tournent separement mais valident leurs offsets apres sauvegarde
        for topic in ("weather_transformed", "weather_aggregates", "weather_anomalies"):
            children.append(subprocess.Popen([sys.executable, "-m", "meteo.storage", "--topic", topic]))
        children.append(subprocess.Popen([sys.executable, "-m", "meteo.current_weather", "--city", args.city,
                                         "--country", args.country, "--interval", str(args.interval)]))
        print("Pipeline continue active :", args.city, args.country, flush=True)
        spark.streams.awaitAnyTermination()
    except KeyboardInterrupt:
        print("Arret de la pipeline")
    finally:
        for query in queries:
            query.stop()
        for child in children:
            child.send_signal(signal.SIGINT)
        for child in children:
            try:
                child.wait(timeout=15)
            except subprocess.TimeoutExpired:
                child.terminate()
        spark.stop()


if __name__ == "__main__":
    main()
