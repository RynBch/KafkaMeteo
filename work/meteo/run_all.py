"""execution finie du tp et verification de toute la chaine."""

import argparse
import subprocess
import sys

from .common import ROOT


def run(module, *arguments):
    # chaque etape doit reussir avant de passer a la suivante
    name = module.replace(".", "-") + "-" + "-".join(arguments[:2]).replace("/", "_")
    log = ROOT / "logs" / (name + ".log")
    log.parent.mkdir(exist_ok=True)
    print("Etape :", module, *arguments, flush=True)
    with log.open("w", encoding="utf-8") as output:
        result = subprocess.run([sys.executable, "-m", module, *arguments], stdout=output, stderr=subprocess.STDOUT)
    if result.returncode:
        print(log.read_text(encoding="utf-8")[-12000:])
        raise RuntimeError("Echec de " + module + " : " + str(log))


def flows(prefix):
    run("meteo.streaming", "transform", "--prefix", prefix, "--once")
    run("meteo.streaming", "aggregate", "--prefix", prefix, "--once")
    for job in ("point", "frequency"):
        run("meteo.anomalies", "--job", job, "--prefix", prefix, "--once")
    for suffix in ("transformed", "aggregates", "anomalies"):
        args = ["--topic", prefix + "_" + suffix, "--until-current"]
        if prefix == "weather_test":
            args += ["--base-path", "/tests-data"]
        run("meteo.storage", *args)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--city", default="Paris")
    parser.add_argument("--country", default="FR")
    parser.add_argument("--skip-download", action="store_true")
    parser.add_argument("--tests-only", action="store_true")
    args = parser.parse_args()
    if not args.tests_only:
        run("meteo.kafka_tools", "init")
        run("meteo.kafka_tools", "hello")
        run("meteo.kafka_tools", "consume", "weather_stream", "--max-messages", "1", "--idle-seconds", "10")
        run("meteo.current_weather", "--city", args.city, "--country", args.country, "--count", "1")
        if not args.skip_download:
            run("meteo.history", "--city", args.city, "--country", args.country)
        run("meteo.storage", "--topic", "weather_history_raw", "--until-current")
        run("meteo.batch")
        run("meteo.storage", "--topic", "weather_records", "--until-current")
        flows("weather")
    # les scenarios controles sont separes des donnees open meteo et de leurs fichiers hdfs
    run("meteo.integration", "seed")
    flows("weather_test")
    # une nouvelle lecture complete prouve que le stockage ne double pas les documents
    run("meteo.storage", "--topic", "weather_test_transformed", "--until-current",
        "--base-path", "/tests-data", "--group", "controle-relecture")
    run("meteo.integration", "verify")
    run("meteo.visualize")
    print("TP termine")


if __name__ == "__main__":
    main()
