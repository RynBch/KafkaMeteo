# TP Kafka meteo

Pipeline executee avec Open-Meteo, Kafka, Spark Structured Streaming et HDFS. Les scripts sont commentes en minuscules sans accents, avec des affichages simples.

Le notebook [TP_Kafka_Meteo.ipynb](work/TP_Kafka_Meteo.ipynb) explique chaque exercice et contient les sorties de l'execution. Le tableau de bord affiche les mesures, les archives, les records, les profils et les anomalies.

## Demarrage

Installer Docker Desktop et reserver environ 8 Go de memoire. Depuis ce dossier :

```powershell
docker compose -p kafkameteo -f compose.yaml up -d --build
docker compose -p kafkameteo -f compose.yaml exec pyspark-notebook python3 -m meteo.run_all
```

Attendre que Kafka et HDFS soient prets avant la seconde commande. La premiere execution telecharge dix annees d'archives et construit les dependances Spark. Les appels API peuvent etre ralentis par les limites de debit. Les archives sont ensuite reutilisees depuis `work/cache/`.

Ouvrir Jupyter sur http://localhost:8888 et le tableau de bord sur http://localhost:8050. Le notebook peut aussi lancer la pipeline si les resultats sont absents. Une lecture statique est disponible dans [le compte rendu HTML](work/results/tp_kafka_meteo.html).

Apres cette execution finie, lancer la collecte continue :

```powershell
docker compose -p kafkameteo -f compose.yaml exec pyspark-notebook python3 -m meteo.live --city Paris --country FR --interval 60
```

Garder cette commande ouverte. `Ctrl+C` arrete les producteurs, consommateurs et traitements. Les services Docker restent actifs et les volumes conservent Kafka et HDFS. `docker compose -p kafkameteo -f compose.yaml stop` arrete les services sans effacer les donnees.

## Correspondance avec le sujet

| Exercice | Travail realise | Fichier |
| --- | --- | --- |
| 1 et 2 | Topics, Hello Kafka et consommateur generique | `work/meteo/kafka_tools.py` |
| 3 et 6 | Producteur par coordonnees ou ville/pays avec geocodage | `work/meteo/current_weather.py` |
| 4 | Horodatage UTC, normalisation et niveaux d'alerte | `work/meteo/spark_common.py`, `streaming.py` |
| 5 | Fenetres de 5 minutes glissant chaque minute | `work/meteo/streaming.py` |
| 7 | Consommateur Kafka vers HDFS, reprise par offsets | `work/meteo/storage.py` |
| 8 | Courbes, niveaux d'alerte et codes meteo dominants | `work/meteo/visualize.py` |
| 9 | Archives horaires des dix dernieres annees completes | `work/meteo/history.py` |
| 10 | Records historiques calcules avec Spark | `work/meteo/batch.py` |
| 11 et 12 | Douze profils, validation, dispersion et quartiles | `work/meteo/batch.py` |
| 13 | Comparaison du streaming aux profils statiques | `work/meteo/anomalies.py` |
| Dernier exercice, aussi numerote 13 | Interface globale et graphiques | `work/dashboard/` |

## Choix de calcul

- Les archives de reference sont les annees completes 2016 a 2025 pour une execution en 2026 : 87 672 heures et 3 653 jours. Le modele historique ERA5 est demande explicitement. Les dates, fenetres et journees sont en UTC.
- Temperature en degres Celsius, vent en m/s. La conversion accepte aussi Fahrenheit, km/h, mph et noeuds. Une unite inconnue est rejetee.
- Vent : moins de 10 donne `level_0`, de 10 a 20 inclus donne `level_1`, au-dessus de 20 donne `level_2`. Chaleur : moins de 25, de 25 a 35 inclus, puis au-dessus de 35.
- Le sujet indique une plage de temperature de « 50 a +60 ». La borne basse est interpretee comme une coquille : le controle utilise -50 a +60. Le vent doit etre entre 0 et 60 m/s. Les valeurs absentes et non finies sont invalides.
- Le jour le plus chaud utilise le maximum horaire de la journee, le plus froid son minimum. La periode la plus pluvieuse est definie comme une journee UTC, avec somme des precipitations horaires. La premiere date departage les egalites.
- Chaque profil mensuel regroupe dix annees : moyenne, ecart type d'echantillon, minimum, maximum, mediane, premier et troisieme quartiles, probabilites de chaleur, de vent et d'au moins une alerte. La grille de douze mois permet de detecter un mois absent. Seuls les profils valides deviennent la reference du streaming.
- Anomalie de temperature : ecart absolu a la moyenne mensuelle strictement superieur a 5 degres. Anomalie de vent : valeur strictement superieure a moyenne + 2 ecarts types.
- Frequence des alertes : comparaison sur une fenetre de 5 minutes, avec au moins 10 mesures et un ecart absolu superieur a `max(0.20, 3 * sqrt(p * (1-p) / n))`. C'est une regle explicite choisie pour le TP. Une collecte peu frequente dans une seule ville peut donc ne produire aucune anomalie de frequence.

## Topics et fichiers

Les topics sont `weather_stream`, `weather_transformed`, `weather_aggregates`, `weather_history_raw`, `weather_records`, `weather_anomalies` et `weather_invalid`. Les slashs du sujet sont utilises dans les chemins HDFS, car ils ne sont pas autorises dans les noms de topics Kafka.

```text
/hdfs-data/France/Paris/
  alerts.json
  aggregates/aggregates.json
  weather_history_raw/data.json
  weather_records/records.json
  seasonal_profile/profiles.json
  seasonal_profile_enriched/2026/profile.json
  anomalies/2026/12/anomalies.json
```

Les fichiers contiennent un document JSON par ligne. `alerts.json` conserve aussi les mesures de niveau zero, afin de tracer toute la serie. Les chemins sont adaptes au pays et a la ville.

Les checkpoints Spark et les offsets Kafka permettent la reprise. La livraison Kafka est au moins une fois ; le stockage HDFS remplace un document ayant le meme `event_id`. Un agregat utilise un identifiant stable par ville et fenetre. La reecriture HDFS convient au volume du TP et exige un seul consommateur ecrivain par topic et destination. Ce stockage n'est pas une transaction distribuee ; pour une panne pendant une reecriture, une relecture Kafka reste necessaire. Les profils statiques sont charges au demarrage : relancer le streaming apres leur recalcul. Le watermark accepte dix minutes de retard.

## Commandes utiles

Toutes les commandes Python ci-dessous sont a executer dans `pyspark-notebook`, via le prefixe `docker compose -p kafkameteo -f compose.yaml exec pyspark-notebook`.

```text
python3 -m meteo.kafka_tools consume weather_stream
python3 -m meteo.current_weather --latitude 48.85341 --longitude 2.3488 --city Paris --country France --count 1
python3 -m meteo.current_weather --city Paris --country FR --count 1
python3 -m meteo.streaming transform --once
python3 -m meteo.streaming aggregate --once
python3 -m meteo.batch
python3 -m meteo.anomalies --job point --once
python3 -m meteo.anomalies --job frequency --once
python3 -m meteo.storage --topic weather_transformed --until-current
python3 -m meteo.run_all --skip-download
python3 -m meteo.run_all --tests-only
python3 -m unittest discover -s tests -v
python3 -m meteo.visualize
```

`--once` utilise le declenchement Spark `availableNow` : il traite les offsets presents puis termine. Sans cette option, les traitements restent actifs. `meteo.run_all` execute les etapes dans l'ordre et conserve leurs journaux dans `work/logs/`.

## Resultats et controles

Les sorties reelles sont conservees dans `work/results/`, notamment `batch_summary.json`, `records.json`, `profiles.json` et `integration_report.json`. Les tests envoient vingt scenarios identifies, un doublon, un message Hello Kafka et une unite invalide dans des topics `weather_test_*`. Ils utilisent `/tests-data` dans HDFS et sont exclus du tableau de bord de production.

Les controles couvrent les bornes, la conversion Fahrenheit et km/h, la deduplication, cinq fenetres glissantes, leur moyenne, les anomalies ponctuelles et de frequence, la relecture HDFS et les annees bissextiles. Une absence d'anomalie dans les vraies mesures est un resultat possible. Les graphiques ne creent aucune mesure manquante.

## Sources

- [Sujet fourni](TP_KAFKA%20(1).pdf)
- [API meteo Open-Meteo](https://open-meteo.com/en/docs)
- [Geocodage Open-Meteo](https://open-meteo.com/en/docs/geocoding-api)
- [Archives Open-Meteo](https://open-meteo.com/en/docs/historical-weather-api)
- [Integration Kafka et Spark 3.5.7](https://spark.apache.org/docs/3.5.7/structured-streaming-kafka-integration.html)

Donnees Open-Meteo sous licence CC BY 4.0, avec attribution aux sources indiquees par leur documentation. Les caches API, volumes Docker, checkpoints et journaux ne sont pas publies.
