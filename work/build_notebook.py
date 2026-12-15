"""construction du notebook de compte rendu a partir des scripts du tp."""

from pathlib import Path
import nbformat as nbf

root = Path(__file__).resolve().parent
cells = []


def md(text):
    cells.append(nbf.v4.new_markdown_cell(text))


def code(text):
    cells.append(nbf.v4.new_code_cell(text))


md("""# TP Kafka meteo

Ce notebook accompagne les scripts du dossier `meteo`. La chaine est : Open-Meteo → Kafka → Spark Structured Streaming → Kafka → HDFS → graphiques et interface.

Les mesures courantes sont comparees a dix annees historiques, puis a des profils mensuels valides. Les scenarios artificiels sont isoles dans `weather_test_*` et `/tests-data`.

Demarrer les services avec `docker compose -p kafkameteo -f compose.yaml up -d --build`, puis ouvrir ce notebook dans Jupyter sur le port 8888. Le premier calcul peut prendre plusieurs minutes.""")
code('''# les scripts utilisent le meme python que le noyau du notebook
import json
import subprocess
import sys
from pathlib import Path
from IPython.display import display, Image
from meteo.common import RESULTS, read_hdfs_json

# si les resultats sont absents on execute toute la chaine avant de les lire
if not (RESULTS / "integration_report.json").exists():
    subprocess.run([sys.executable, "-m", "meteo.run_all"], check=True)

def result(name):
    return json.loads((RESULTS / name).read_text(encoding="utf-8"))

def run(module, *args):
    # cette fonction permet de relancer une etape depuis une cellule
    subprocess.run([sys.executable, "-m", module, *args], check=True)

print("Resultats disponibles")''')
md("""## Exercices 1 et 2 : premier message et consommateur

`meteo.kafka_tools init` cree les topics. `hello` publie `{"msg":"Hello Kafka"}`. Le consommateur prend le nom du topic en argument et affiche chaque JSON recu, jusqu'a une interruption ou une limite demandee.

Commande interactive : `python3 -m meteo.kafka_tools consume weather_stream`. Les lectures de ce notebook s'arretent aux offsets de fin observes pour rester executables.""")
code('''# on verifie le message reellement conserve par kafka
from meteo.kafka_tools import snapshot
messages = snapshot("weather_stream")
print("Messages bruts :", len(messages))
print("Hello Kafka present :", any(m.get("msg") == "Hello Kafka" for m in messages))''')
md("""## Exercices 3 et 6 : producteur et geocodage

`current_weather` accepte latitude et longitude, ou ville et pays. Le geocodeur choisit la ville correspondante dans le pays demande. Le producteur appelle Open-Meteo, ajoute les metadonnees et publie le resultat. `--count 1` limite l'execution a une mesure ; sans limite, une mesure est demandee chaque minute.

Exemple : `python3 -m meteo.current_weather --city Paris --country FR --count 1`. Les unites sont demandees explicitement : Celsius et m/s. La reponse API brute est conservee dans le message.""")
code('''# la copie locale correspond a une reponse open meteo obtenue pendant lexecution
sample = result("current_sample.json")
for key in ("city", "country", "event_time", "temperature", "windspeed", "temperature_unit", "windspeed_unit"):
    print(key, ":", sample[key])''')
md("""## Exercice 4 : transformation Spark

`streaming transform` lit les JSON avec un schema explicite, convertit la date et les unites, controle les mesures et attribue les niveaux d'alerte. Open-Meteo peut omettre les secondes : le parseur complete cette partie avant la conversion en timestamp.

| Niveau | Vent en m/s | Temperature en Celsius |
| --- | --- | --- |
| level_0 | < 10 | < 25 |
| level_1 | 10 a 20 inclus | 25 a 35 inclus |
| level_2 | > 20 | > 35 |

Les doublons sont reconnus par `event_id`, avec checkpoint et watermark de dix minutes. Hello Kafka et les mesures invalides sont exclus du flux meteo.""")
code('''# ces messages proviennent du traitement spark et non dun calcul de remplacement
transformed = snapshot("weather_transformed")
print("Mesures transformees :", len(transformed))
display(transformed[-1] if transformed else {})''')
md("""## Exercice 5 : fenetres glissantes

Chaque fenetre dure cinq minutes et avance d'une minute. Spark calcule moyenne, minimum et maximum de temperature, nombres d'alertes par type et niveau, nombre de mesures en alerte et nombre total d'alertes. Une mesure peut compter deux alertes si le vent et la chaleur depassent les seuils.

Le mode `update` publie les nouvelles versions des fenetres dans Kafka. Leur identifiant stable permet au consommateur HDFS de remplacer les versions precedentes.""")
code('''# on conserve la derniere version de chaque fenetre pour la presentation
windows = list({r["event_id"]: r for r in snapshot("weather_aggregates")}.values())
print("Fenetres :", len(windows))
display(windows[:1])''')
md("""## Exercice 7 : stockage HDFS

Le consommateur `storage` ecrit un JSON par ligne dans `/hdfs-data/{country}/{city}/alerts.json`. Les offsets sont valides apres l'ecriture. Une relecture remplace les memes identifiants ; les mesures de niveau zero sont conservees pour les courbes.

Le traitement est au moins une fois. Le consommateur unique du TP reecrit le fichier pour mettre a jour les documents ; ce mecanisme ne constitue pas une transaction distribuee. Kafka permet de rejouer les messages en cas de besoin.""")
code('''# on controle ici le fichier hdfs effectivement ecrit par le consommateur
logs = read_hdfs_json("/hdfs-data/France/Paris/alerts.json")
print("Documents HDFS :", len(logs))
print("Identifiants distincts :", len({r["event_id"] for r in logs}))''')
md("""## Exercice 8 : visualisation des logs

Les courbes utilisent les mesures HDFS. Un seul point affiche une seule mesure. Les graphiques ne completent pas les dates absentes avec des valeurs inventees. Le tableau de bord calcule egalement le code meteo WMO dominant par pays.""")
code('''# les images ont ete generees a partir des sorties reelles
for name in ("live_temperature.png", "live_windspeed.png", "alert_levels.png"):
    display(Image(filename=str(RESULTS / name)))''')
md("""## Exercice 9 : dix annees historiques

`history` appelle l'API archive Open-Meteo par annee, avec le modele ERA5 et des donnees horaires. Pour 2026, la reference couvre les annees completes 2016 a 2025. Les reponses sont mises en cache, publiees dans `weather_history_raw` puis sauvegardees dans HDFS.

Les annees bissextiles sont prises en compte : 3 653 jours representent 87 672 heures. Les noms de topics utilisent des caracteres autorises ; les slashs du sujet restent dans les chemins HDFS.""")
code('''# ces effectifs sont calcules par spark sur les fichiers hdfs
summary = result("batch_summary.json")
display(summary)
assert summary["raw_hours"] == 87672
assert summary["invalid_hours"] == 0''')
md("""## Exercice 10 : records climatiques

Spark regroupe les heures par jour UTC. Le jour le plus chaud utilise le maximum horaire, le plus froid le minimum horaire. La rafale maximale donne le record de vent. La periode pluvieuse retenue est une journee UTC, avec somme des precipitations horaires. La premiere date departage les egalites. Les quatre records sont publies dans Kafka et sauvegardes dans HDFS.""")
code('''# on affiche les records issus du calcul batch
for record in result("records.json"):
    print(record["record"], ":", record["day"], record["value"], record["unit"])
display(Image(filename=str(RESULTS / "historical_series.png")))''')
md("""## Exercices 11 et 12 : profils saisonniers et validation

Pour chaque mois, Spark calcule moyenne, ecart type d'echantillon, minimum, maximum, mediane, premier et troisieme quartiles pour la temperature et le vent. Les probabilites d'alerte sont les proportions de mesures depassant les seuils.

Une grille de douze mois detecte un mois absent. Les profils controles sont ecrits dans `seasonal_profile_enriched/2026/profile.json`. La plage de temperature est interpretee comme -50 a +60 degres, car la borne basse positive du sujet semble etre une coquille. Le vent est controle entre 0 et 60 m/s. Un profil invalide n'alimente pas la comparaison temps reel.""")
code('''# le mois de juillet fournit un exemple complet de profil enrichi
profiles = result("profiles.json")
print("Profils :", len(profiles))
print("Profils valides :", sum(p["is_valid"] for p in profiles))
display(next(p for p in profiles if p["month"] == 7))
display(Image(filename=str(RESULTS / "seasonal_profiles.png")))''')
md("""## Exercice 13 : anomalies batch contre streaming

Le flux est joint aux profils statiques sur pays, ville et mois. Une temperature est anormale si son ecart absolu a la moyenne depasse cinq degres. Le vent est anormal au-dessus de moyenne + deux ecarts types.

Les frequences d'alerte sont comparees sur cinq minutes, a partir de dix mesures, avec un seuil `max(0.20, 3 * sqrt(p * (1-p) / n))`. Cette regle est un choix de mise en oeuvre du TP. Chaque anomalie indique la variable, la valeur observee, la reference, le seuil, le type, la ville et la date. Les anomalies vont dans Kafka puis dans HDFS par annee et mois.

Les profils sont charges au demarrage du traitement : il faut relancer le streaming apres un recalcul des profils.""")
code('''# aucune anomalie dans les vraies mesures reste un resultat possible
anomalies = snapshot("weather_anomalies")
print("Anomalies reelles :", len(anomalies))
display(anomalies[:3])''')
md("""## Verification de la chaine

Vingt scenarios controles couvrent les bornes, la conversion Fahrenheit et km/h, une mesure normale, une vague de chaleur, une pointe de vent et une frequence inhabituelle. Un doublon et deux messages invalides completent le test. Les scenarios sont separes des vraies donnees. Le consommateur HDFS est relance avec un autre groupe pour verifier la relecture sans doublon.""")
code('''# le rapport provient des lectures kafka et hdfs apres les vrais traitements spark
report = result("integration_report.json")
for name, passed in report["checks"].items():
    print(name, ":", "ok" if passed else "echec")
assert report["passed"]
print("Scenarios :", report["fixture_messages"])
print("Fenetres de test :", report["windows"])''')
md("""## Dernier exercice : interface globale

Le serveur `dashboard/server.py` fournit les donnees HDFS et les sorties batch a une interface HTML, CSS et JavaScript. Ouvrir http://localhost:8050 : mesures courantes, evolution historique, records, profils et anomalies sont accessibles par onglet et ville. L'interface se rafraichit toutes les dix secondes. La collecte continue se lance avec `python3 -m meteo.live --city Paris --country FR`.

Sources : [Open-Meteo](https://open-meteo.com/en/docs), [archives](https://open-meteo.com/en/docs/historical-weather-api), [geocodage](https://open-meteo.com/en/docs/geocoding-api), [Spark et Kafka](https://spark.apache.org/docs/3.5.7/structured-streaming-kafka-integration.html). Les donnees et leurs fournisseurs sont attribues dans la documentation Open-Meteo.""")
nb = nbf.v4.new_notebook(cells=cells, metadata={"kernelspec": {"display_name": "Python 3", "language": "python", "name": "python3"}})
nbf.write(nb, root / "TP_Kafka_Meteo.ipynb")
print("Notebook cree")
