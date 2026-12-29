"""
DAG ORION Vélib' : rattrapage de la météo passée (ticket C5), lancé à la main.

Source : Open-Meteo Historical Forecast API (historical-forecast-api.open-meteo.com),
même format et mêmes variables que l'API de prévision utilisée chaque heure,
sans les 5 jours de délai de l'archive ERA5.

Pour chaque commune de ref/communes.csv et chaque heure de la période :
  1. telecharger : JSON brut compressé dans raw/meteo_historique/
  2. charger     : upsert dans dwh.dim_meteo (est_prevision = faux)

Paramètres (formulaire du bouton Trigger) :
  date_debut : premier jour à rattraper, AAAA-MM-JJ (défaut : début de la collecte)
  date_fin   : dernier jour, AAAA-MM-JJ (vide = hier)
"""

import gzip
import json
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

import pandas as pd
import requests
from airflow.sdk import Param, dag, task, get_current_context
from airflow.providers.postgres.hooks.postgres import PostgresHook

DATA_DIR = Path("/opt/airflow/data")
COMMUNES_CSV = DATA_DIR / "ref" / "communes.csv"
RAW_DIR = DATA_DIR / "raw" / "meteo_historique"

URL = "https://historical-forecast-api.open-meteo.com/v1/forecast"
VARIABLES = "temperature_2m,precipitation,wind_speed_10m"
TAILLE_PAQUET = 20
CONN_DWH = "orion_dwh"


def periode() -> tuple[date, date]:
    p = get_current_context()["params"]
    debut = date.fromisoformat(p["date_debut"])
    fin = date.fromisoformat(p["date_fin"]) if p.get("date_fin") else date.today() - timedelta(days=1)
    if fin < debut:
        raise ValueError(f"date_fin ({fin}) avant date_debut ({debut})")
    if (fin - debut).days > 92:
        raise ValueError("Période de plus de 92 jours : la découper en plusieurs lancements")
    return debut, fin


def aplatir(blocs: list[dict], ingere: str) -> pd.DataFrame:
    """Réponse Open-Meteo (une par commune) -> une ligne par commune et par heure."""
    morceaux = []
    for bloc in blocs:
        h = pd.DataFrame(bloc["hourly"])
        h["commune"] = bloc["commune"]
        morceaux.append(h)
    m = pd.concat(morceaux, ignore_index=True)
    m = m.rename(columns={"time": "heure_utc", "temperature_2m": "temperature",
                          "wind_speed_10m": "vent"})
    m["heure_utc"] = pd.to_datetime(m["heure_utc"], utc=True)
    m["est_prevision"] = False
    m["ingested_at"] = pd.Timestamp(ingere)
    return m[["commune", "heure_utc", "temperature", "precipitation", "vent",
              "est_prevision", "ingested_at"]].drop_duplicates(["commune", "heure_utc"])


@dag(
    dag_id="orion_meteo_rattrapage",
    schedule=None,                       # uniquement à la main
    start_date=datetime(2026, 12, 11),
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 2, "retry_delay": timedelta(minutes=2),
                  "execution_timeout": timedelta(minutes=20)},
    tags=["orion", "meteo", "rattrapage"],
    params={
        "date_debut": Param("2026-12-11", type="string",
                            description="Premier jour à rattraper (AAAA-MM-JJ)"),
        "date_fin": Param(None, type=["null", "string"],
                          description="Dernier jour (AAAA-MM-JJ). Vide = hier."),
    },
)
def orion_meteo_rattrapage():

    @task
    def telecharger() -> str:
        debut, fin = periode()
        communes = pd.read_csv(COMMUNES_CSV, sep=";", encoding="utf-8-sig")
        blocs = []
        for i in range(0, len(communes), TAILLE_PAQUET):
            paquet = communes.iloc[i:i + TAILLE_PAQUET]
            params = {
                "latitude": ",".join(paquet["lat"].astype(str)),
                "longitude": ",".join(paquet["lon"].astype(str)),
                "hourly": VARIABLES,
                "timezone": "UTC",
                "start_date": debut.isoformat(),
                "end_date": fin.isoformat(),
            }
            r = requests.get(URL, params=params, timeout=120)
            r.raise_for_status()
            reponse = r.json()
            if isinstance(reponse, dict):
                reponse = [reponse]
            if len(reponse) != len(paquet):
                raise ValueError(f"{len(reponse)} réponses pour {len(paquet)} communes")
            for commune, bloc in zip(paquet["commune"], reponse):
                bloc["commune"] = commune
                blocs.append(bloc)

        RAW_DIR.mkdir(parents=True, exist_ok=True)
        chemin = RAW_DIR / f"meteo_{debut:%Y%m%d}_{fin:%Y%m%d}.json.gz"
        with gzip.open(chemin, "wt", encoding="utf-8") as f:
            json.dump({"ingested_at": datetime.now(timezone.utc).isoformat(),
                       "debut": debut.isoformat(), "fin": fin.isoformat(), "blocs": blocs},
                      f, ensure_ascii=False)
        return str(chemin)

    @task
    def charger(chemin_raw: str) -> dict:
        with gzip.open(chemin_raw, "rt", encoding="utf-8") as f:
            brut = json.load(f)
        m = aplatir(brut["blocs"], brut["ingested_at"])

        # Contrôles qualité
        nb_jours = (date.fromisoformat(brut["fin"]) - date.fromisoformat(brut["debut"])).days + 1
        attendu = 24 * nb_jours
        par_commune = m.groupby("commune")["heure_utc"].count()
        if (par_commune < attendu).any():
            raise ValueError(f"Heures manquantes : {par_commune[par_commune < attendu].to_dict()}")
        if m[["temperature", "precipitation", "vent"]].isna().mean().max() > 0.05:
            raise ValueError("Plus de 5 % de valeurs manquantes")
        hors = m[~m.temperature.between(-30, 50) | (m.precipitation < 0) | (m.vent < 0)]
        if not hors.empty:
            raise ValueError(f"{len(hors)} valeurs aberrantes")

        cols = list(m.columns)
        sql = (f"INSERT INTO dwh.dim_meteo ({', '.join(cols)}) "
               f"VALUES ({', '.join(['%s'] * len(cols))}) "
               "ON CONFLICT (commune, heure_utc) DO UPDATE SET "
               + ", ".join(f"{c} = EXCLUDED.{c}" for c in cols if c not in ("commune", "heure_utc")))
        lignes = [(r.commune, r.heure_utc.to_pydatetime(),
                   None if pd.isna(r.temperature) else float(r.temperature),
                   None if pd.isna(r.precipitation) else float(r.precipitation),
                   None if pd.isna(r.vent) else float(r.vent),
                   False, r.ingested_at.to_pydatetime())
                  for r in m.itertuples(index=False)]

        conn = PostgresHook(postgres_conn_id=CONN_DWH).get_conn()
        try:
            with conn.cursor() as cur:
                cur.executemany(sql, lignes)
                cur.execute("SELECT COUNT(*) FROM dwh.dim_meteo WHERE heure_utc BETWEEN %s AND %s",
                            (m.heure_utc.min().to_pydatetime(), m.heure_utc.max().to_pydatetime()))
                en_base = cur.fetchone()[0]
            conn.commit()
        except Exception:
            conn.rollback()
            raise
        finally:
            conn.close()

        print(f"{brut['debut']} -> {brut['fin']} : {m.commune.nunique()} communes, "
              f"{len(lignes)} lignes chargées, {en_base} lignes en base sur la période")
        return {"lignes": len(lignes), "communes": int(m.commune.nunique())}

    charger(telecharger())


orion_meteo_rattrapage()
