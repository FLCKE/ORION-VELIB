"""
DAG ORION Vélib' : collecte temps réel des disponibilités (toutes les 5 minutes).

Source : flux GBFS officiel Vélib' Métropole, station_status.json (mis à jour chaque minute).
Écrit le JSON brut, compressé, dans :
    raw/velib/status/date=AAAA-MM-JJ/heure=HH/status_AAAAMMJJ_HHMM.json.gz   (UTC)

Contrôles : nombre de stations suffisant ET fraîcheur réelle de la donnée
(lastUpdatedOther pour le flux ; last_reported, rafraîchi par lots, sert seulement
à détecter une panne grave).
"""

import gzip
import json
from datetime import datetime, timedelta, timezone
from pathlib import Path

import requests
from airflow.sdk import dag, task, get_current_context

URL_STATUS = ("https://velib-metropole-opendata.smovengo.cloud/opendata/"
              "Velib_Metropole/station_status.json")
RAW_DIR = Path("/opt/airflow/data/raw/velib/status")
NB_STATIONS_MIN = 1000


@dag(
    dag_id="orion_velib_collecte",
    schedule="*/5 * * * *",
    start_date=datetime(2026, 12, 11),
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 2, "retry_delay": timedelta(minutes=1),
                  "execution_timeout": timedelta(minutes=3)},
    tags=["orion", "velib"],
)
def orion_velib_collecte():

    @task
    def collecter() -> str:
        r = requests.get(URL_STATUS, timeout=60)
        r.raise_for_status()
        flux = r.json()
        stations = flux["data"]["stations"]

        # Contrôle 1 : volume
        if len(stations) < NB_STATIONS_MIN:
            raise ValueError(f"Seulement {len(stations)} stations reçues")

        # Contrôle 2a : le flux lui-même est vivant (régénéré récemment)
        maintenant = datetime.now(timezone.utc)
        maj_flux = datetime.fromtimestamp(flux.get("lastUpdatedOther", 0), tz=timezone.utc)
        if maintenant - maj_flux > timedelta(minutes=10):
            raise ValueError(f"Flux figé : généré il y a {maintenant - maj_flux}")

        # Contrôle 2b : les stations ne sont pas restées sans nouvelles trop longtemps
        maj_stations = datetime.fromtimestamp(
            max(s.get("last_reported", 0) for s in stations), tz=timezone.utc)
        age = maintenant - maj_stations
        if age > timedelta(hours=2):
            raise ValueError(f"Stations sans actualisation depuis {age}")
        print(f"Flux OK - dernière actualisation d'une station il y a {age}")

        t = get_current_context()["data_interval_end"]
        dossier = RAW_DIR / f"date={t:%Y-%m-%d}" / f"heure={t:%H}"
        dossier.mkdir(parents=True, exist_ok=True)
        chemin = dossier / f"status_{t:%Y%m%d_%H%M}.json.gz"
        with gzip.open(chemin, "wb") as f:
            f.write(r.content)                    # brut tel que reçu
        return str(chemin)

    collecter()


orion_velib_collecte()