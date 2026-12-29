"""
DAG ORION Vélib' : référentiel des stations et des communes (une fois par jour).

Source : jeu « Vélib - Vélos et bornes » sur data.gouv (copie quotidienne : parfait pour
des informations qui changent rarement, inadapté au temps réel).

Produit :
  ref/stations.csv  : une ligne par station (station_code, nom, commune, lat, lon, capacite)
                      -> alimentera dim_station
  ref/communes.csv  : une ligne par commune (commune, lat, lon, nb_stations)
                      -> utilisé par le DAG météo
  ref/historique/date=AAAA-MM-JJ/ : copies datées des deux fichiers
"""

from datetime import datetime, timedelta
from io import BytesIO
from pathlib import Path

import pandas as pd
import requests
from airflow.sdk import dag, task, get_current_context

URL_REF = ("https://tabular-api.data.gouv.fr/api/resources/"
           "0845c838-6f18-40c3-936f-da204107759a/data/csv/")
REF_DIR = Path("/opt/airflow/data/ref")

COLONNES = {
    "Identifiant station": "station_code",
    "Nom station": "nom",
    "Nom communes équipées": "commune",
    "Capacité de la station": "capacite",
    "Coordonnées géographiques": "coords",
}
NB_STATIONS_MIN = 1000
NB_COMMUNES_MIN = 40


def ecrire(df: pd.DataFrame, chemin: Path):
    """Écriture atomique : fichier temporaire puis renommage."""
    chemin.parent.mkdir(parents=True, exist_ok=True)
    tmp = chemin.with_suffix(".tmp")
    df.to_csv(tmp, index=False, sep=";", encoding="utf-8-sig")
    tmp.replace(chemin)


@dag(
    dag_id="orion_communes_ref",
    schedule="30 2 * * *",
    start_date=datetime(2026, 12, 11),
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 2, "retry_delay": timedelta(minutes=10),
                  "execution_timeout": timedelta(minutes=10)},
    tags=["orion", "velib", "referentiel"],
)
def orion_communes_ref():

    @task
    def construire_referentiels() -> str:
        r = requests.get(URL_REF, timeout=120)
        r.raise_for_status()
        df = pd.read_csv(BytesIO(r.content), encoding="utf-8")

        manquantes = set(COLONNES) - set(df.columns)
        if manquantes:
            raise KeyError(f"Colonnes absentes : {manquantes}. Reçues : {list(df.columns)}")

        # Stations
        st = df[list(COLONNES)].rename(columns=COLONNES).dropna(subset=["station_code", "coords"])
        st["station_code"] = st["station_code"].astype(str).str.strip()
        st = st.drop_duplicates("station_code")
        coords = st["coords"].str.split(",", expand=True)
        st["lat"] = coords[0].astype(float).round(6)
        st["lon"] = coords[1].astype(float).round(6)
        st["capacite"] = pd.to_numeric(st["capacite"], errors="coerce").astype("Int64")
        stations = st[["station_code", "nom", "commune", "lat", "lon", "capacite"]].sort_values("station_code")

        # Communes : centre des stations
        communes = (stations.groupby("commune")
                            .agg(lat=("lat", "mean"), lon=("lon", "mean"),
                                 nb_stations=("station_code", "count"))
                            .round({"lat": 4, "lon": 4})
                            .reset_index()
                            .sort_values("commune"))

        # Contrôles qualité
        if len(stations) < NB_STATIONS_MIN:
            raise ValueError(f"Seulement {len(stations)} stations")
        if len(communes) < NB_COMMUNES_MIN:
            raise ValueError(f"Seulement {len(communes)} communes")
        hors = stations[~stations.lat.between(48.6, 49.1) | ~stations.lon.between(2.0, 2.7)]
        if not hors.empty:
            raise ValueError(f"{len(hors)} stations hors zone, ex. {hors.head(3).to_dict('records')}")

        ecrire(stations, REF_DIR / "stations.csv")
        ecrire(communes, REF_DIR / "communes.csv")

        jour = get_current_context()["data_interval_end"]
        hist = REF_DIR / "historique" / f"date={jour:%Y-%m-%d}"
        ecrire(stations, hist / "stations.csv")
        ecrire(communes, hist / "communes.csv")

        print(f"{len(stations)} stations, {len(communes)} communes")
        return str(REF_DIR)

    construire_referentiels()


orion_communes_ref()