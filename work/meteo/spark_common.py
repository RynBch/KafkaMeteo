"""schemas et transformations spark partages par le batch et le streaming."""

from pyspark.sql import SparkSession, functions as F, types as T

from .common import BROKER, ROOT

SCHEMA = T.StructType([
    T.StructField(name, kind) for name, kind in [
        ("event_id", T.StringType()), ("event_time", T.StringType()),
        ("ingested_at", T.StringType()), ("city", T.StringType()), ("country", T.StringType()),
        ("country_code", T.StringType()), ("latitude", T.DoubleType()), ("longitude", T.DoubleType()),
        ("temperature", T.DoubleType()), ("windspeed", T.DoubleType()), ("wind_gusts", T.DoubleType()),
        ("precipitation", T.DoubleType()), ("weather_code", T.IntegerType()),
        ("temperature_unit", T.StringType()), ("windspeed_unit", T.StringType()),
        ("source", T.StringType()), ("is_test", T.BooleanType()),
        ("wind_alert_level", T.StringType()), ("heat_alert_level", T.StringType())]])


def session(name):
    # le driver est dans le notebook et les calculs sont soumis au master du cluster
    spark = (SparkSession.builder.appName(name).master("spark://spark-master:7077")
        .config("spark.driver.host", "pyspark-notebook")
        .config("spark.driver.memory", "2g").config("spark.executor.memory", "2g")
        .config("spark.cores.max", "2").config("spark.sql.shuffle.partitions", "6")
        .config("spark.sql.session.timeZone", "UTC").getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
    return spark


def read_stream(spark, topic):
    # le checkpoint garde la progression et earliest sert seulement au premier lancement
    return (spark.readStream.format("kafka").option("kafka.bootstrap.servers", BROKER)
            .option("subscribe", topic).option("startingOffsets", "earliest")
            .option("failOnDataLoss", "true").load())


def parse_messages(raw):
    return raw.select(F.from_json(F.col("value").cast("string"), SCHEMA).alias("data")).select("data.*")


def normalize(df):
    # les valeurs historiques sont deja normalisees mais le flux accepte aussi les km par heure
    # open meteo omet les secondes et spark demande un format explicite dans ce cas
    df = df.withColumn("event_time", F.to_timestamp(
        F.regexp_replace("event_time", r"(T\d{2}:\d{2})(Z|[+-]\d{2}:?\d{2})?$", "$1:00$2")))
    df = df.withColumn("temperature", F.when(F.col("temperature_unit").isin("fahrenheit", "F", "°F"),
        (F.col("temperature") - 32) * 5 / 9).when(
        F.col("temperature_unit").isin("celsius", "C", "°C"), F.col("temperature")))
    factor = F.when(F.col("windspeed_unit").isin("m/s", "ms"), 1.0).when(
        F.col("windspeed_unit").isin("km/h", "kmh"), 1 / 3.6).when(
        F.col("windspeed_unit") == "mph", 0.44704).when(F.col("windspeed_unit").isin("kn", "knots"), 0.514444)
    return (df.withColumn("windspeed", F.col("windspeed") * factor)
            .withColumn("wind_gusts", F.col("wind_gusts") * factor)
            .withColumn("windspeed_unit", F.lit("m/s"))
            .withColumn("temperature_unit", F.lit("celsius")))


def valid_condition():
    # les champs absents ou les unites inconnues ne doivent pas devenir des alertes normales
    return (F.col("event_id").isNotNull() & F.col("event_time").isNotNull()
            & F.col("city").isNotNull() & F.col("country").isNotNull()
            & F.col("temperature").between(-50, 60) & F.col("windspeed").between(0, 60)
            & ~F.isnan("temperature") & ~F.isnan("windspeed"))


def with_alerts(df):
    # a dix et vingt metres par seconde le vent est au niveau un
    # a vingt cinq et trente cinq degres la chaleur est au niveau un
    return (df.withColumn("wind_alert_level", F.when(F.col("windspeed") < 10, "level_0")
                         .when(F.col("windspeed") <= 20, "level_1").otherwise("level_2"))
            .withColumn("heat_alert_level", F.when(F.col("temperature") < 25, "level_0")
                         .when(F.col("temperature") <= 35, "level_1").otherwise("level_2")))


def kafka_columns(df):
    # lid est aussi la cle kafka pour pouvoir reconnaitre les mises a jour de fenetre
    return df.select(F.col("event_id").cast("string").alias("key"),
                     F.to_json(F.struct(*[F.col(c) for c in df.columns])).alias("value"))


def start_stream(df, topic, checkpoint, once=False, output_mode="append"):
    writer = (kafka_columns(df).writeStream.format("kafka")
              .option("kafka.bootstrap.servers", BROKER).option("topic", topic)
              .option("checkpointLocation", str(ROOT / "checkpoints" / checkpoint))
              .outputMode(output_mode))
    # available now traite un ensemble fini pour la verification puis termine proprement
    writer = writer.trigger(availableNow=True) if once else writer.trigger(processingTime="10 seconds")
    return writer.start()


def write_stream(df, topic, checkpoint, once=False, output_mode="append"):
    query = start_stream(df, topic, checkpoint, once, output_mode)
    query.awaitTermination()
    print("Flux termine :", topic)


def aggregates(df):
    # une mesure peut compter une alerte de vent et une alerte de chaleur
    # on distingue donc le nombre dalertes du nombre de mesures en alerte
    heat = F.col("heat_alert_level").isin("level_1", "level_2")
    wind = F.col("wind_alert_level").isin("level_1", "level_2")
    expressions = [F.count("*").alias("measurements"), F.avg("temperature").alias("temp_mean"),
        F.min("temperature").alias("temp_min"), F.max("temperature").alias("temp_max"),
        F.sum(F.when(heat | wind, 1).otherwise(0)).alias("measurements_with_alert")]
    for kind in ("wind", "heat"):
        for level in (1, 2):
            expressions.append(F.sum(F.when(F.col(kind + "_alert_level") == "level_" + str(level), 1)
                                    .otherwise(0)).alias(kind + "_level_" + str(level)))
    result = (df.withWatermark("event_time", "10 minutes")
        .groupBy("country", "city", F.window("event_time", "5 minutes", "1 minute")).agg(*expressions)
        .select("country", "city", F.col("window.start").alias("window_start"),
                F.col("window.end").alias("window_end"),
                "measurements", "temp_mean", "temp_min", "temp_max", "measurements_with_alert",
                "wind_level_1", "wind_level_2", "heat_level_1", "heat_level_2"))
    return (result.withColumn("total_alerts", F.col("wind_level_1") + F.col("wind_level_2")
                              + F.col("heat_level_1") + F.col("heat_level_2"))
        .withColumn("event_id", F.sha2(F.concat_ws("|", "country", "city", F.col("window_start").cast("string")), 256)))
