"""records climatiques et profils mensuels calcules avec spark sur hdfs."""

import argparse
import json
from datetime import datetime

from pyspark.sql import Window, functions as F

from .common import city_path, producer, save_result, send, stable_id, write_hdfs_json
from .spark_common import SCHEMA, normalize, session, valid_condition, with_alerts


def rows_json(df):
    # seules les petites tables agregees reviennent sur le driver
    return [json.loads(row) for row in df.toJSON().collect()]


def compute(spark, profile_year):
    path = "hdfs://namenode:9000/hdfs-data/*/*/weather_history_raw/*.json"
    raw = normalize(spark.read.schema(SCHEMA).json(path).dropDuplicates(["event_id"]))
    total = raw.count()
    invalid = raw.filter(~F.coalesce(valid_condition(), F.lit(False)))
    invalid_count = invalid.count()
    data = with_alerts(raw.filter(valid_condition())).cache()
    valid_count = data.count()
    print("Mesures historiques :", total)
    print("Mesures historiques invalides :", invalid_count)

    # le profil mensuel rassemble toutes les annees de la periode de reference
    data = data.withColumn("month", F.month("event_time"))
    heat = F.col("heat_alert_level") != "level_0"
    wind = F.col("wind_alert_level") != "level_0"
    monthly = data.groupBy("country", "city", "month").agg(
        F.count("*").alias("sample_count"), F.avg("temperature").alias("temp_mean"),
        F.avg("windspeed").alias("wind_mean"), F.stddev_samp("temperature").alias("temp_std"),
        F.stddev_samp("windspeed").alias("wind_std"), F.min("temperature").alias("temp_min"),
        F.max("temperature").alias("temp_max"), F.min("windspeed").alias("wind_min"),
        F.max("windspeed").alias("wind_max"),
        F.expr("percentile(temperature, array(0.25, 0.5, 0.75))").alias("temp_quantiles"),
        F.expr("percentile(windspeed, array(0.25, 0.5, 0.75))").alias("wind_quantiles"),
        F.avg(F.when(heat, 1.0).otherwise(0.0)).alias("heat_alert_probability"),
        F.avg(F.when(wind, 1.0).otherwise(0.0)).alias("wind_alert_probability"),
        F.avg(F.when(heat | wind, 1.0).otherwise(0.0)).alias("any_alert_probability"))
    monthly = (monthly.withColumn("temp_q25", F.col("temp_quantiles")[0])
        .withColumn("temp_median", F.col("temp_quantiles")[1])
        .withColumn("temp_q75", F.col("temp_quantiles")[2])
        .withColumn("wind_q25", F.col("wind_quantiles")[0])
        .withColumn("wind_median", F.col("wind_quantiles")[1])
        .withColumn("wind_q75", F.col("wind_quantiles")[2]).drop("temp_quantiles", "wind_quantiles"))

    # la grille complete detecte aussi un mois entier absent du fichier
    cities = raw.select("country", "city").distinct()
    grid = cities.crossJoin(spark.range(1, 13).select(F.col("id").cast("int").alias("month")))
    quality = raw.withColumn("month", F.month("event_time")).groupBy("country", "city", "month").agg(
        F.count("*").alias("raw_count"),
        F.sum(F.when(~F.coalesce(valid_condition(), F.lit(False)), 1).otherwise(0)).alias("invalid_count"))
    monthly = (grid.join(monthly, ["country", "city", "month"], "left")
        .join(quality, ["country", "city", "month"], "left")
        .withColumn("is_valid", F.coalesce((F.col("sample_count") > 1)
            & (F.col("invalid_count") == 0) & F.col("temp_min").between(-50, 60)
            & F.col("temp_max").between(-50, 60) & F.col("wind_min").between(0, 60)
            & F.col("wind_max").between(0, 60) & F.col("temp_std").isNotNull()
            & F.col("wind_std").isNotNull(), F.lit(False)))
        .withColumn("profile_year", F.lit(profile_year)))
    bounds = raw.agg(F.min("event_time"), F.max("event_time")).first()
    monthly = monthly.withColumn("reference_start", F.lit(str(bounds[0]))).withColumn("reference_end", F.lit(str(bounds[1])))
    profiles = rows_json(monthly.orderBy("country", "city", "month"))
    for city in rows_json(cities):
        subset = [p for p in profiles if p["city"] == city["city"] and p["country"] == city["country"]]
        root = city_path(city["country"], city["city"])
        write_hdfs_json(root + "/seasonal_profile/profiles.json", subset)
        # seuls les profils controles alimentent la reference batch contre speed
        validated = [p for p in subset if p["is_valid"]]
        write_hdfs_json(root + "/seasonal_profile_enriched/" + str(profile_year) + "/profile.json", validated)

    # la precipitation est la somme horaire precedente : la journee est un choix explicite de periode
    daily = (data.withColumn("day", F.to_date("event_time")).groupBy("country", "city", "day")
        .agg(F.avg("temperature").alias("temperature"), F.max("temperature").alias("temp_max"),
             F.min("temperature").alias("temp_min"), F.avg("windspeed").alias("windspeed"),
             F.max("wind_gusts").alias("wind_gusts"), F.sum("precipitation").alias("precipitation")))
    # la premiere date departage deux records identiques
    records = []
    for variable, column, descending in [("hottest_day", "temp_max", True), ("coldest_day", "temp_min", False),
                                          ("strongest_gust", "wind_gusts", True), ("wettest_day", "precipitation", True)]:
        order = F.desc(column) if descending else F.asc(column)
        ranked = daily.withColumn("rank", F.row_number().over(Window.partitionBy("country", "city").orderBy(order, "day")))
        for record in rows_json(ranked.filter("rank = 1").select("country", "city", "day", F.col(column).alias("value"))):
            record.update({"record": variable, "unit": "celsius" if "day" in variable and variable != "wettest_day"
                           else "mm/day" if variable == "wettest_day" else "m/s",
                           "reference_start": str(bounds[0]), "reference_end": str(bounds[1])})
            record["event_id"] = stable_id(record["country"], record["city"], variable, str(bounds[0]), str(bounds[1]))
            records.append(record)
    client = producer()
    for record in records:
        send(client, "weather_records", record).get(timeout=30)
    client.close()
    daily_rows = rows_json(daily.orderBy("country", "city", "day"))
    save_result("historical_daily.json", daily_rows)
    save_result("profiles.json", profiles)
    save_result("records.json", records)
    codes = data.groupBy("country", "weather_code").count()
    codes_rank = Window.partitionBy("country").orderBy(F.desc("count"), "weather_code")
    save_result("weather_codes.json", rows_json(codes.withColumn("rank", F.row_number().over(codes_rank))
        .filter("rank = 1").drop("rank")))
    summary = {"raw_hours": total, "valid_hours": valid_count, "invalid_hours": invalid_count,
               "cities": cities.count(), "profiles": len(profiles),
               "valid_profiles": sum(p["is_valid"] for p in profiles), "days": len(daily_rows), "records": len(records)}
    save_result("batch_summary.json", summary)
    print("Profils valides :", summary["valid_profiles"])
    print("Records :", len(records))
    data.unpersist()
    return summary


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--profile-year", type=int, default=datetime.now().year)
    args = parser.parse_args()
    spark = session("meteo-historique-profils")
    try:
        compute(spark, args.profile_year)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
