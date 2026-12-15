"""comparaison du flux courant aux profils saisonniers historiques."""

import argparse
from pyspark.sql import Window, functions as F

from .spark_common import parse_messages, read_stream, session, write_stream


def load_profiles(spark):
    # pour une ville et un mois on garde la derniere version valide de la reference
    profiles = spark.read.json("hdfs://namenode:9000/hdfs-data/*/*/seasonal_profile_enriched/*/profile.json")
    rank = Window.partitionBy("country", "city", "month").orderBy(F.desc("profile_year"))
    return profiles.filter("is_valid = true").withColumn("rank", F.row_number().over(rank)).filter("rank = 1").drop("rank")


def point_anomalies(data, profiles):
    # une jointure gauche garde la distinction entre reference absente et mesure normale
    joined = (data.withColumn("month", F.month("event_time"))
              .join(F.broadcast(profiles), ["country", "city", "month"], "left"))
    candidates = F.array(
        F.struct(F.lit("temperature").alias("variable"), F.col("temperature").alias("observed_value"),
            F.col("temp_mean").alias("expected_value"), F.lit(5.0).alias("threshold"),
            (F.abs(F.col("temperature") - F.col("temp_mean")) > 5).alias("is_anomaly"),
            F.when(F.col("temperature") > F.col("temp_mean"), "heat_wave").otherwise("cold_spell").alias("anomaly_type")),
        F.struct(F.lit("windspeed").alias("variable"), F.col("windspeed").alias("observed_value"),
            F.col("wind_mean").alias("expected_value"), (2 * F.col("wind_std")).alias("threshold"),
            (F.col("windspeed") > F.col("wind_mean") + 2 * F.col("wind_std")).alias("is_anomaly"),
            F.lit("strong_wind").alias("anomaly_type")))
    return (joined.withColumn("comparison", F.explode(candidates)).filter("comparison.is_anomaly = true")
        .select("event_id", "event_time", "country", "city", "month", "profile_year", "is_test", "comparison.*")
        .withColumn("event_id", F.sha2(F.concat_ws("|", "event_id", "variable"), 256)))


def frequency_anomalies(data, profiles):
    # on compare des frequences sur une fenetre et non une seule observation binaire
    measured = (data.withWatermark("event_time", "10 minutes")
        .groupBy("country", "city", F.window("event_time", "5 minutes", "1 minute"))
        .agg(F.count("*").alias("sample_count"),
             F.avg(F.when(F.col("heat_alert_level") != "level_0", 1.0).otherwise(0.0)).alias("observed_heat"),
             F.avg(F.when(F.col("wind_alert_level") != "level_0", 1.0).otherwise(0.0)).alias("observed_wind"))
        .withColumn("event_time", F.col("window.start")).withColumn("month", F.month("event_time"))
        .join(F.broadcast(profiles.drop("sample_count")), ["country", "city", "month"]))
    candidates = []
    for kind in ("heat", "wind"):
        probability = F.col(kind + "_alert_probability")
        # dix observations et un ecart dau moins vingt points limitent les alertes sur petit echantillon
        threshold = F.greatest(F.lit(0.20), 3 * F.sqrt(probability * (1 - probability) / F.col("sample_count")))
        candidates.append(F.struct(F.lit(kind + "_alert_frequency").alias("variable"),
            F.col("observed_" + kind).alias("observed_value"), probability.alias("expected_value"),
            threshold.alias("threshold"), ((F.col("sample_count") >= 10)
                & (F.abs(F.col("observed_" + kind) - probability) > threshold)).alias("is_anomaly"),
            F.lit("unusual_alert_frequency").alias("anomaly_type")))
    return (measured.withColumn("comparison", F.explode(F.array(*candidates)))
        .filter("comparison.is_anomaly = true")
        .select("country", "city", "event_time", "profile_year", "sample_count", "comparison.*")
        .withColumn("event_id", F.sha2(F.concat_ws("|", "country", "city", F.col("event_time").cast("string"), "variable"), 256)))


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--job", choices=["point", "frequency"], default="point")
    parser.add_argument("--prefix", default="weather")
    parser.add_argument("--once", action="store_true")
    args = parser.parse_args()
    spark = session("meteo-anomalies-" + args.job)
    try:
        profiles = load_profiles(spark)
        data = parse_messages(read_stream(spark, args.prefix + "_transformed"))
        data = data.withColumn("event_time", F.to_timestamp("event_time"))
        result = point_anomalies(data, profiles) if args.job == "point" else frequency_anomalies(data, profiles)
        write_stream(result, args.prefix + "_anomalies", args.prefix + "-anomalies-" + args.job,
                     args.once, "append" if args.job == "point" else "update")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
