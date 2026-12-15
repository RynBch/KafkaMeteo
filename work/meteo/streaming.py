"""transformations du flux et agregats par fenetre glissante."""

import argparse
from pyspark.sql import functions as F

from .spark_common import aggregates, normalize, parse_messages, read_stream, session, valid_condition, with_alerts, write_stream


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("job", choices=["transform", "aggregate"])
    parser.add_argument("--prefix", default="weather")
    parser.add_argument("--once", action="store_true")
    args = parser.parse_args()
    spark = session("meteo-" + args.job)
    try:
        if args.job == "transform":
            source = normalize(parse_messages(read_stream(spark, args.prefix + "_stream")))
            # le premier message hello kafka est volontairement exclu des mesures meteo
            valid = with_alerts(source.filter(valid_condition()))
            valid = valid.withWatermark("event_time", "10 minutes").dropDuplicates(["event_id"])
            if args.once:
                # un passage fini permet de verifier aussi la voie des messages invalides
                invalid = source.filter(~F.coalesce(valid_condition(), F.lit(False)))
                invalid = invalid.withColumn("event_id", F.sha2(F.to_json(F.struct(*invalid.columns)), 256))
                write_stream(invalid, args.prefix + "_invalid", args.prefix + "-invalid-v2", True)
            write_stream(valid, args.prefix + "_transformed", args.prefix + "-transform-v2", args.once)
        else:
            source = parse_messages(read_stream(spark, args.prefix + "_transformed"))
            source = source.withColumn("event_time", F.to_timestamp("event_time"))
            write_stream(aggregates(source), args.prefix + "_aggregates",
                         args.prefix + "-aggregate", args.once, "update")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
