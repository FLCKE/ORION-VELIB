"""
DAG ORION Vélib' : collecte horaire de la météo Open-Meteo, par commune.

Chaque heure (à hh:05 UTC) :
  1. collecter : lit ref/communes.csv, appelle l'API de prévision Open-Meteo par paquets
                 de 20 communes et enregistre la réponse brute (JSON compressé) dans raw/meteo/
  2. nettoyer  : aplatit le JSON en une ligne par commune et par heure -> clean/meteo/
  3. verifier  : contrôles qualité (heures manquantes, valeurs aberrantes)

Prérequis : ref/communes.csv (colonnes commune ; lat ; lon ; nb_stations),
produit par le DAG orion_communes_ref.
"""

import gzip
import json
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pandas as pd
import requests
from airflow.sdk import dag, task, get_current_context

DATA_DIR = Path("/opt/airflow/data")
COMMUNES_CSV = DATA_DIR / "ref" / "communes.csv"
RAW_DIR = DATA_DIR / "raw" / "meteo"
CLEAN_DIR = DATA_DIR / "clean" / "meteo"

URL = "https://api.open-meteo.com/v1/forecast"
VARIABLES = "temperature_2m,precipitation,wind_speed_10m"
TAILLE_PAQUET = 20  # communes par appel API


@dag(
    dag_id="orion_meteo_horaire",
    schedule="5 * * * *",               # chaque heure à hh:05
    start_date=datetime(2026, 12, 11),
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 3, "retry_delay": timedelta(minutes=5),
                  "execution_timeout": timedelta(minutes=10)},
    tags=["orion", "meteo"],
)
def orion_meteo_horaire():

    @task
    def collecter() -> str:
        if not COMMUNES_CSV.exists():
            raise FileNotFoundError(
                f"{COMMUNES_CSV} introuvable : lance d'abord le DAG orion_communes_ref")
        communes = pd.read_csv(COMMUNES_CSV, sep=";", encoding="utf-8-sig")

        blocs = []
        for i in range(0, len(communes), TAILLE_PAQUET):
            paquet = communes.iloc[i:i + TAILLE_PAQUET]
            params = {
                "latitude": ",".join(paquet["lat"].astype(str)),
                "longitude": ",".join(paquet["lon"].astype(str)),
                "hourly": VARIABLES,
                "timezone": "UTC",          # tout en UTC, comme la collecte Vélib'
                "past_days": 1,             # l'observé des dernières 24 h
                "forecast_days": 2,         # la prévision des prochaines heures
            }
            r = requests.get(URL, params=params, timeout=60)
            r.raise_for_status()
            reponse = r.json()
            if isinstance(reponse, dict):   # une seule commune -> pas de liste
                reponse = [reponse]
            if len(reponse) != len(paquet):
                raise ValueError(f"{len(reponse)} réponses pour {len(paquet)} communes")
            for commune, bloc in zip(paquet["commune"], reponse):
                bloc["commune"] = commune
                blocs.append(bloc)

        t = get_current_context()["data_interval_end"]
        dossier = RAW_DIR / f"date={t:%Y-%m-%d}" / f"heure={t:%H}"
        dossier.mkdir(parents=True, exist_ok=True)
        chemin = dossier / f"meteo_{t:%Y%m%d_%H%M}.json.gz"
        with gzip.open(chemin, "wt", encoding="utf-8") as f:
            json.dump({"ingested_at": datetime.now(timezone.utc).isoformat(), "blocs": blocs},
                      f, ensure_ascii=False)
        return str(chemin)

    @task
    def nettoyer(chemin_raw: str) -> str:
        with gzip.open(chemin_raw, "rt", encoding="utf-8") as f:
            brut = json.load(f)

        morceaux = []
        for bloc in brut["blocs"]:
            h = pd.DataFrame(bloc["hourly"])
            h["commune"] = bloc["commune"]
            morceaux.append(h)
        meteo = pd.concat(morceaux, ignore_index=True)

        meteo = meteo.rename(columns={"time": "heure_utc", "temperature_2m": "temperature",
                                      "wind_speed_10m": "vent"})
        meteo["heure_utc"] = pd.to_datetime(meteo["heure_utc"])

        # Distingue l'observé (heures passées) de la prévision (heures à venir)
        t = get_current_context()["data_interval_end"]
        meteo["est_prevision"] = meteo["heure_utc"] >= pd.Timestamp(t).tz_localize(None).floor("h")
        meteo["ingested_at"] = brut["ingested_at"]

        meteo = (meteo.drop_duplicates(["commune", "heure_utc"])
                      [["commune", "heure_utc", "temperature", "precipitation", "vent",
                        "est_prevision", "ingested_at"]])

        dossier = CLEAN_DIR / f"date={t:%Y-%m-%d}"
        dossier.mkdir(parents=True, exist_ok=True)
        chemin = dossier / f"meteo_{t:%Y%m%d_%H%M}.csv"
        meteo.to_csv(chemin, index=False, sep=";", encoding="utf-8-sig")
        return str(chemin)

    @task
    def verifier(chemin_clean: str) -> str:
        df = pd.read_csv(chemin_clean, sep=";", encoding="utf-8-sig")

        heures = df.groupby("commune")["heure_utc"].count()
        if (heures < 24).any():
            raise ValueError(f"Heures manquantes : {heures[heures < 24].to_dict()}")

        if df[["temperature", "precipitation", "vent"]].isna().mean().max() > 0.05:
            raise ValueError("Plus de 5 % de valeurs manquantes")

        hors = df[~df.temperature.between(-30, 50) | (df.precipitation < 0) | (df.vent < 0)]
        if not hors.empty:
            raise ValueError(f"{len(hors)} valeurs aberrantes, ex. : {hors.head(3).to_dict('records')}")

        print(f"OK : {df.commune.nunique()} communes, {len(df)} lignes")
        return chemin_clean

    verifier(nettoyer(collecter()))


orion_meteo_horaire()