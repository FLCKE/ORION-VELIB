"""
DAG ORION Vélib' : ETL horaire (intégration vers l'étoile).

Étape 1 (ce fichier) : nettoyer_velib
    raw/velib/status/date=…/heure=HH/status_*.json.gz  (12 relevés GBFS de l'heure, UTC)
      -> clean/disponibilites/date=…/heure=HH.parquet
    Une ligne par station et par relevé, colonnes typées et renommées,
    horodatages en UTC, doublons supprimés, anomalies marquées.

Étape 2 : calculer_departs
    clean/disponibilites/…/heure=HH.parquet (+ dernier relevé de l'heure précédente)
      -> clean/departs/date=…/heure=HH.parquet
    Une ligne par station : départs (somme des baisses), arrivées (somme des hausses),
    vélos moyens, nombre de relevés. Règle D-004.

Étape 3 : charger_dimensions  (connexion Airflow : orion_dwh)
    ref/stations.csv            -> dwh.dim_station  (upsert)
    clean/meteo/…/meteo_*.csv   -> dwh.dim_meteo    (upsert ; une valeur plus récente
                                   remplace une plus ancienne, jamais l'inverse)
    dwh.dim_date est pré-remplie par sql/01_schema_etoile.sql : on vérifie juste la date.

Étape 4 : charger_faits  (après calculer_departs ET charger_dimensions)
    clean/departs/…/heure=HH.parquet -> dwh.fait_departs (l'heure est remplacée en entier)
    Les stations absentes de dim_station sont écartées et listées dans les logs :
    elles seront chargées au prochain passage, une fois le référentiel mis à jour.

Étape 0 (E6) : attendre_releves (capteur)
    Attend le relevé de hh:55 avant de nettoyer, au plus 20 min ; passé hh+1:10,
    continue quand même (nettoyer_velib exige alors au moins 10 relevés sur 12).

Étape 5 (E5) : controler_heure
    Contrôles sur l'heure chargée, résultat écrit dans dwh.qualite_heures
    (ok / alerte / erreur) ; une erreur fait échouer le run.

Le run de hh:15 traite l'heure complète précédente : le run de 10:15 UTC traite 09:00 -> 10:00.
"""

import gzip
import json
import re
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pandas as pd
from airflow.sdk import Param, dag, task, get_current_context
from airflow.providers.postgres.hooks.postgres import PostgresHook

DATA_DIR = Path("/opt/airflow/data")
RAW_DIR = DATA_DIR / "raw" / "velib" / "status"
CLEAN_DIR = DATA_DIR / "clean" / "disponibilites"

RELEVES_MIN = 10                      # sur 12 attendus par heure
# last_reported est rafraîchi par lots (~1 h) : il ne suit pas les changements de vélos.
# Il sert seulement à repérer une station qui ne communique plus du tout.
SEUIL_PERIME = timedelta(minutes=90)
PART_PERIMEE_MAX = 0.30               # au-delà, la source a probablement un problème
MOTIF_NOM = re.compile(r"status_(\d{8}_\d{4})\.json\.gz$")


def types_velos(types) -> tuple[int, int]:
    """GBFS : [{"mechanical": 3}, {"ebike": 2}] ou {"mechanical": 3, "ebike": 2} -> (3, 2)."""
    if isinstance(types, dict):
        types = [types]
    meca = elec = 0
    for t in types or []:
        meca += int(t.get("mechanical", 0))
        elec += int(t.get("ebike", 0))
    return meca, elec


DEPARTS_DIR = DATA_DIR / "clean" / "departs"
# Une variation plus forte en 5 min est attribuée à une régulation (camion) et non à des usagers
SEUIL_REGULATION = 15


def calculer_departs_df(dispo: pd.DataFrame, precedent: pd.DataFrame | None,
                        heure: datetime) -> tuple[pd.DataFrame, dict]:
    """Départs et arrivées par station pour une heure (règle D-004).

    dispo     : relevés nettoyés de l'heure (sortie de nettoyer_velib)
    precedent : dernier relevé de l'heure précédente, pour ne pas perdre la variation
                entre hh-1:55 et hh:00 (None si absent)
    """
    cols = ["station_code", "ts_releve", "velos_dispo", "is_stale", "incoherent", "en_service"]
    d = dispo[cols].copy()
    if precedent is not None and not precedent.empty:
        d = pd.concat([precedent[cols], d], ignore_index=True)
    d = d.sort_values(["station_code", "ts_releve"])

    # Un relevé est utilisable s'il est frais, cohérent et la station en service
    d["valide"] = ~d["is_stale"] & ~d["incoherent"] & d["en_service"]
    g = d.groupby("station_code")
    d["delta"] = g["velos_dispo"].diff()
    d["valide_prec"] = g["valide"].shift(1).fillna(False).astype(bool)

    # Une variation compte si ses DEUX relevés sont utilisables
    ok = d["delta"].notna() & d["valide"] & d["valide_prec"]
    regulation = ok & (d["delta"].abs() > SEUIL_REGULATION)
    usagers = ok & ~regulation

    d["departs"] = (-d["delta"]).where(usagers & (d["delta"] < 0), 0)
    d["arrivees"] = d["delta"].where(usagers & (d["delta"] > 0), 0)

    # On ne garde que les relevés de l'heure pour les moyennes et les comptes
    dans_heure = d["ts_releve"] >= pd.Timestamp(heure)
    faits = (d[dans_heure].groupby("station_code")
                          .agg(departs=("departs", "sum"), arrivees=("arrivees", "sum"),
                               velos_moyens=("velos_dispo", "mean"),
                               nb_releves=("ts_releve", "nunique"))
                          .reset_index())
    faits["departs"] = faits["departs"].astype(int)
    faits["arrivees"] = faits["arrivees"].astype(int)
    faits["velos_moyens"] = faits["velos_moyens"].astype(float).round(2)

    h_paris = pd.Timestamp(heure).tz_convert("Europe/Paris")
    faits["heure_utc"] = pd.Timestamp(heure)
    faits["date_paris"] = h_paris.date()
    faits["heure_paris"] = h_paris.hour

    stats = {"variations_regulation": int(regulation.sum()),
             "variations_ignorees": int((d["delta"].notna() & ~ok).sum())}
    return faits, stats


REF_STATIONS = DATA_DIR / "ref" / "stations.csv"
METEO_DIR = DATA_DIR / "clean" / "meteo"
CONN_DWH = "orion_dwh"
QUALITE_DDL = """CREATE TABLE IF NOT EXISTS dwh.qualite_heures (
    heure_utc TIMESTAMPTZ PRIMARY KEY, nb_stations INTEGER NOT NULL,
    releves_min SMALLINT NOT NULL, departs INTEGER NOT NULL, arrivees INTEGER NOT NULL,
    communes_meteo SMALLINT NOT NULL, departs_j_moins_7 INTEGER,
    statut TEXT NOT NULL CHECK (statut IN ('ok', 'alerte', 'erreur')),
    messages TEXT, controle_le TIMESTAMPTZ NOT NULL DEFAULT now())"""
ATTENTE_MAX_RELEVES = timedelta(minutes=10)   # au-delà de hh+1:00 + 10 min, on n'attend plus
RATIO_DEPARTS_ARRIVEES = (0.5, 2.0)            # hors de cet intervalle : alerte
ECART_SEMAINE_MAX = 5                          # départs x5 ou /5 par rapport à J-7 : alerte
MOTIF_METEO = re.compile(r"meteo_(\d{8}_\d{4})\.csv$")


def _valeur_sql(v):
    """Convertit une valeur pandas/numpy en type Python accepté par le pilote PostgreSQL."""
    if v is None or (not isinstance(v, (list, tuple)) and pd.isna(v)):
        return None
    if isinstance(v, pd.Timestamp):
        return v.to_pydatetime()
    if hasattr(v, "item"):          # numpy.int64, numpy.bool_, numpy.float64…
        return v.item()
    return v


def upsert(conn, table: str, df: pd.DataFrame, cles: list[str], condition: str | None = None) -> int:
    """INSERT … ON CONFLICT (cles) DO UPDATE : relancer ne crée jamais de doublon.

    condition : clause optionnelle limitant la mise à jour, ex.
                "dwh.dim_meteo.ingested_at <= EXCLUDED.ingested_at"
    """
    if df.empty:
        return 0
    cols = list(df.columns)
    maj = ", ".join(f"{c} = EXCLUDED.{c}" for c in cols if c not in cles)
    sql = (f"INSERT INTO {table} ({', '.join(cols)}) "
           f"VALUES ({', '.join(['%s'] * len(cols))}) "
           f"ON CONFLICT ({', '.join(cles)}) DO UPDATE SET {maj}")
    if condition:
        sql += f" WHERE {condition}"
    lignes = [tuple(_valeur_sql(v) for v in r) for r in df.itertuples(index=False, name=None)]
    with conn.cursor() as cur:
        cur.executemany(sql, lignes)
    return len(lignes)


def preparer_dim_station(chemin: Path) -> pd.DataFrame:
    st = pd.read_csv(chemin, sep=";", encoding="utf-8-sig", dtype={"station_code": str})
    st = st.rename(columns={"lat": "latitude", "lon": "longitude"})
    st["station_code"] = st["station_code"].str.strip()
    st["capacite"] = pd.to_numeric(st["capacite"], errors="coerce").astype("Int64")
    st["maj_le"] = pd.Timestamp.now(tz="UTC")
    return st[["station_code", "nom", "commune", "latitude", "longitude", "capacite", "maj_le"]]


def choisir_fichier_meteo(heure: datetime) -> Path | None:
    """Fichier météo à charger pour une heure donnée.

    Un fichier produit à T couvre de T-24 h (observé) à T+48 h (prévision).
    Priorité : le premier fichier produit après la fin de l'heure (il en contient
    l'OBSERVÉ) ; sinon le dernier qui la couvre en prévision ; sinon le plus récent.
    """
    fichiers = []
    for f in METEO_DIR.rglob("meteo_*.csv"):
        m = MOTIF_METEO.search(f.name)
        if m:
            fichiers.append((pd.to_datetime(m.group(1), format="%Y%m%d_%H%M", utc=True), f))
    if not fichiers:
        return None
    fichiers.sort()
    h = pd.Timestamp(heure)
    observe = [f for ts, f in fichiers if h + pd.Timedelta(hours=1) <= ts <= h + pd.Timedelta(hours=24)]
    if observe:
        return observe[0]
    prevision = [f for ts, f in fichiers if ts - pd.Timedelta(hours=1) <= h < ts + pd.Timedelta(hours=48)]
    if prevision:
        return prevision[-1]
    return fichiers[-1][1]


def preparer_dim_meteo(chemin: Path) -> pd.DataFrame:
    m = pd.read_csv(chemin, sep=";", encoding="utf-8-sig")
    m["heure_utc"] = pd.to_datetime(m["heure_utc"], utc=True)
    m["ingested_at"] = pd.to_datetime(m["ingested_at"], utc=True)
    m["est_prevision"] = m["est_prevision"].astype(bool)
    return m[["commune", "heure_utc", "temperature", "precipitation", "vent",
              "est_prevision", "ingested_at"]]


def heure_a_traiter() -> datetime:
    """Heure UTC à traiter : celle du paramètre si fourni, sinon l'heure complète précédente."""
    ctx = get_current_context()
    choisie = ctx["params"].get("heure_utc")
    if choisie:
        return datetime.strptime(choisie, "%Y-%m-%dT%H").replace(tzinfo=timezone.utc)
    fin = ctx["data_interval_end"]
    return fin.replace(minute=0, second=0, microsecond=0) - timedelta(hours=1)


@dag(
    dag_id="orion_etl_horaire",
    schedule="15 * * * *",
    start_date=datetime(2026, 12, 11),
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 2, "retry_delay": timedelta(minutes=5),
                  "execution_timeout": timedelta(minutes=20)},
    tags=["orion", "etl"],
    params={
        "heure_utc": Param(
            None, type=["null", "string"],
            description="Lancement manuel : heure à traiter, format AAAA-MM-JJTHH (UTC). "
                        "Vide = l'heure complète précédente.",
        )
    },
)
def orion_etl_horaire():

    @task.sensor(poke_interval=60, timeout=20 * 60, mode="reschedule")
    def attendre_releves() -> bool:
        """E6 : ne pas nettoyer une heure dont la collecte n'est pas finie."""
        h = heure_a_traiter()
        dernier_creneau = h + timedelta(minutes=55)
        dernier = (RAW_DIR / f"date={dernier_creneau:%Y-%m-%d}" / f"heure={h:%H}"
                   / f"status_{dernier_creneau:%Y%m%d_%H%M}.json.gz")
        if dernier.exists():
            return True
        if datetime.now(timezone.utc) >= h + timedelta(hours=1) + ATTENTE_MAX_RELEVES:
            print(f"{dernier.name} absent après le délai : on continue avec les relevés présents")
            return True
        print(f"En attente de {dernier.name}")
        return False

    @task
    def nettoyer_velib() -> str:
        h = heure_a_traiter()
        dossier = RAW_DIR / f"date={h:%Y-%m-%d}" / f"heure={h:%H}"
        fichiers = sorted(dossier.glob("status_*.json.gz"))
        if len(fichiers) < RELEVES_MIN:
            raise ValueError(f"{len(fichiers)} relevés dans {dossier} (au moins {RELEVES_MIN} attendus)")

        lignes = []
        for f in fichiers:
            m = MOTIF_NOM.search(f.name)
            if not m:
                continue
            ts_releve = pd.to_datetime(m.group(1), format="%Y%m%d_%H%M", utc=True)
            with gzip.open(f, "rt", encoding="utf-8") as fh:
                stations = json.load(fh)["data"]["stations"]
            for s in stations:
                meca, elec = types_velos(s.get("num_bikes_available_types"))
                lignes.append({
                    "station_code": str(s.get("stationCode", s.get("station_id"))).strip(),
                    "ts_releve": ts_releve,
                    "velos_dispo": s.get("num_bikes_available"),
                    "velos_meca": meca,
                    "velos_elec": elec,
                    "bornes_libres": s.get("num_docks_available"),
                    "en_service": bool(s.get("is_installed")) and bool(s.get("is_renting")),
                    "retour_possible": bool(s.get("is_returning")),
                    "maj_station": s.get("last_reported"),
                })

        dispo = pd.DataFrame(lignes)
        for c in ["velos_dispo", "velos_meca", "velos_elec", "bornes_libres"]:
            dispo[c] = pd.to_numeric(dispo[c], errors="coerce").astype("Int64")
        dispo["maj_station"] = pd.to_datetime(dispo["maj_station"], unit="s", utc=True, errors="coerce")

        # Doublons : une seule ligne par station et par relevé
        dispo = dispo.drop_duplicates(["station_code", "ts_releve"])

        # Marquage des anomalies (on garde les lignes, l'ETL décidera quoi en faire)
        dispo["is_stale"] = (dispo["ts_releve"] - dispo["maj_station"]) > SEUIL_PERIME
        dispo["incoherent"] = (
            (dispo["velos_dispo"] < 0)
            | (dispo["bornes_libres"] < 0)
            | (dispo["velos_meca"] + dispo["velos_elec"] != dispo["velos_dispo"])
        ).fillna(True)

        # Contrôles qualité sur l'ensemble de l'heure
        part_perimee = dispo["is_stale"].mean()
        if part_perimee > PART_PERIMEE_MAX:
            raise ValueError(f"{part_perimee:.0%} des lignes sont périmées : source en panne ?")
        nb_stations = dispo["station_code"].nunique()
        if nb_stations < 1000:
            raise ValueError(f"Seulement {nb_stations} stations distinctes sur l'heure")

        # Contrôle de vie du flux : sur une heure, des stations doivent avoir bougé
        # (c'est le vrai test de fraîcheur, last_reported n'étant pas fiable)
        nb_actives = int((dispo.groupby("station_code")["velos_dispo"].nunique() > 1).sum())
        if nb_actives == 0:
            raise ValueError("Aucune station n'a bougé sur l'heure : flux figé ?")

        # Écriture : un fichier par heure (réécrit à l'identique si on relance -> idempotent)
        sortie_dir = CLEAN_DIR / f"date={h:%Y-%m-%d}"
        sortie_dir.mkdir(parents=True, exist_ok=True)
        sortie = sortie_dir / f"heure={h:%H}.parquet"
        dispo.to_parquet(sortie, index=False)

        print(f"{h:%Y-%m-%d %H}h UTC : {len(fichiers)} relevés, {nb_stations} stations, "
              f"{len(dispo)} lignes, {nb_actives} stations actives, {part_perimee:.1%} périmées, "
              f"{dispo['incoherent'].sum()} incohérentes")
        return str(sortie)

    @task
    def calculer_departs(chemin_dispo: str) -> str:
        h = heure_a_traiter()
        dispo = pd.read_parquet(chemin_dispo)

        # Dernier relevé de l'heure précédente, s'il existe
        hp = h - timedelta(hours=1)
        fichier_prec = CLEAN_DIR / f"date={hp:%Y-%m-%d}" / f"heure={hp:%H}.parquet"
        precedent = None
        if fichier_prec.exists():
            p = pd.read_parquet(fichier_prec)
            precedent = p[p["ts_releve"] == p["ts_releve"].max()]
        else:
            print(f"Pas de fichier {fichier_prec} : la variation de hh:00 ne sera pas comptée")

        faits, stats = calculer_departs_df(dispo, precedent, h)

        if len(faits) < 1000:
            raise ValueError(f"Seulement {len(faits)} stations dans les faits")

        sortie_dir = DEPARTS_DIR / f"date={h:%Y-%m-%d}"
        sortie_dir.mkdir(parents=True, exist_ok=True)
        sortie = sortie_dir / f"heure={h:%H}.parquet"
        faits.to_parquet(sortie, index=False)

        print(f"{h:%Y-%m-%d %H}h UTC : {len(faits)} stations, {faits.departs.sum()} départs, "
              f"{faits.arrivees.sum()} arrivées, {stats['variations_regulation']} variations "
              f"de régulation écartées, {stats['variations_ignorees']} ignorées (relevé invalide)")
        return str(sortie)

    @task
    def charger_dimensions() -> dict:
        h = heure_a_traiter()
        conn = PostgresHook(postgres_conn_id=CONN_DWH).get_conn()
        try:
            # dim_station
            if not REF_STATIONS.exists():
                raise FileNotFoundError(f"{REF_STATIONS} absent : lance orion_communes_ref")
            n_st = upsert(conn, "dwh.dim_station", preparer_dim_station(REF_STATIONS),
                          ["station_code"])

            # dim_meteo (l'observé, plus récent, remplace la prévision ; jamais l'inverse)
            fichier = choisir_fichier_meteo(h)
            n_me = 0
            if fichier is None:
                print("Aucun fichier météo : dim_meteo non mise à jour")
            else:
                n_me = upsert(conn, "dwh.dim_meteo", preparer_dim_meteo(fichier),
                              ["commune", "heure_utc"],
                              condition="dwh.dim_meteo.ingested_at <= EXCLUDED.ingested_at")

            # dim_date : pré-remplie, on vérifie seulement que le jour existe
            jour = pd.Timestamp(h).tz_convert("Europe/Paris").date()
            with conn.cursor() as cur:
                cur.execute("SELECT 1 FROM dwh.dim_date WHERE date_paris = %s", (jour,))
                if cur.fetchone() is None:
                    raise ValueError(f"{jour} absent de dim_date : étendre le calendrier")

                # Couverture météo de l'heure traitée (avertissement, pas bloquant)
                cur.execute("SELECT COUNT(*) FROM dwh.dim_meteo WHERE heure_utc = %s",
                            (pd.Timestamp(h).to_pydatetime(),))
                couverture = cur.fetchone()[0]
            conn.commit()
        except Exception:
            conn.rollback()
            raise
        finally:
            conn.close()

        if couverture == 0:
            print(f"ATTENTION : aucune météo pour {h:%Y-%m-%d %H}h UTC (ticket C5 : rattrapage)")
        print(f"dim_station : {n_st} stations | dim_meteo : {n_me} lignes depuis "
              f"{fichier.name if fichier else '-'} | météo de l'heure : {couverture} communes")
        return {"stations": n_st, "meteo": n_me, "communes_meteo_heure": couverture}

    @task
    def charger_faits(chemin_departs: str) -> dict:
        h = heure_a_traiter()
        faits = pd.read_parquet(chemin_departs)
        faits["heure_utc"] = pd.to_datetime(faits["heure_utc"], utc=True)
        if (faits["heure_utc"] != pd.Timestamp(h)).any():
            raise ValueError(f"Le fichier {chemin_departs} ne correspond pas à l'heure {h}")

        conn = PostgresHook(postgres_conn_id=CONN_DWH).get_conn()
        try:
            with conn.cursor() as cur:
                cur.execute("SELECT station_code FROM dwh.dim_station")
                connues = {r[0] for r in cur.fetchall()}

            inconnues = sorted(set(faits["station_code"]) - connues)
            if len(inconnues) > 50:
                raise ValueError(f"{len(inconnues)} stations absentes de dim_station : "
                                 "référentiel à mettre à jour (orion_communes_ref)")
            faits = faits[faits["station_code"].isin(connues)]

            colonnes = ["station_code", "heure_utc", "date_paris", "heure_paris",
                        "departs", "arrivees", "velos_moyens", "nb_releves"]
            # L'heure est remplacée en entier (dans la même transaction) : une relance
            # donne exactement le résultat du dernier calcul, sans ligne orpheline.
            with conn.cursor() as cur:
                cur.execute("DELETE FROM dwh.fait_departs WHERE heure_utc = %s",
                            (pd.Timestamp(h).to_pydatetime(),))
            n = upsert(conn, "dwh.fait_departs", faits[colonnes], ["station_code", "heure_utc"])

            # Contrôle : la base contient bien une ligne par station chargée pour cette heure
            with conn.cursor() as cur:
                cur.execute("SELECT COUNT(*), COALESCE(SUM(departs), 0) "
                            "FROM dwh.fait_departs WHERE heure_utc = %s",
                            (pd.Timestamp(h).to_pydatetime(),))
                nb_base, departs_base = cur.fetchone()
            if nb_base != n:
                raise ValueError(f"{nb_base} lignes en base pour {n} chargées")
            conn.commit()
        except Exception:
            conn.rollback()
            raise
        finally:
            conn.close()

        if inconnues:
            print(f"ATTENTION : {len(inconnues)} station(s) hors référentiel écartée(s) : {inconnues}")
        print(f"{h:%Y-%m-%d %H}h UTC : {n} lignes dans fait_departs, {departs_base} départs")
        return {"lignes": n, "departs": int(departs_base), "stations_ecartees": inconnues}

    @task
    def controler_heure(resultat_chargement: dict) -> dict:
        """E5 : contrôles sur l'heure chargée, journalisés dans dwh.qualite_heures."""
        h = heure_a_traiter()
        hp = pd.Timestamp(h).to_pydatetime()
        conn = PostgresHook(postgres_conn_id=CONN_DWH).get_conn()
        try:
            with conn.cursor() as cur:
                cur.execute(QUALITE_DDL)
                cur.execute("SELECT COUNT(*), COALESCE(SUM(departs), 0), COALESCE(SUM(arrivees), 0), "
                            "MIN(heure_paris), COALESCE(MIN(nb_releves), 0) "
                            "FROM dwh.fait_departs WHERE heure_utc = %s", (hp,))
                nb, dep, arr, heure_paris, releves_min = cur.fetchone()
                cur.execute("SELECT COUNT(DISTINCT commune) FROM dwh.dim_meteo WHERE heure_utc = %s", (hp,))
                communes_meteo = cur.fetchone()[0]
                cur.execute("SELECT COUNT(DISTINCT commune) FROM dwh.dim_station")
                communes_total = cur.fetchone()[0]
                cur.execute("SELECT SUM(departs) FROM dwh.fait_departs WHERE heure_utc = %s",
                            (hp - timedelta(days=7),))
                dep_j7 = cur.fetchone()[0]

                erreurs, alertes = [], []
                if nb < 1000:
                    erreurs.append(f"seulement {nb} stations chargées")
                if heure_paris is not None and 7 <= heure_paris <= 21 and dep == 0:
                    erreurs.append("aucun départ en pleine journée")
                if arr and not (RATIO_DEPARTS_ARRIVEES[0] <= dep / arr <= RATIO_DEPARTS_ARRIVEES[1]):
                    alertes.append(f"départs/arrivées déséquilibrés ({dep}/{arr})")
                if communes_meteo < communes_total:
                    alertes.append(f"météo pour {communes_meteo} communes sur {communes_total}")
                if releves_min and releves_min < 12:
                    alertes.append(f"au moins une station n'a que {releves_min} relevés sur 12")
                if dep_j7:
                    r = dep / dep_j7
                    if r > ECART_SEMAINE_MAX or r < 1 / ECART_SEMAINE_MAX:
                        alertes.append(f"départs {dep} contre {dep_j7} il y a 7 jours")
                statut = "erreur" if erreurs else ("alerte" if alertes else "ok")
                messages = " ; ".join(erreurs + alertes) or None

                cur.execute(
                    "INSERT INTO dwh.qualite_heures (heure_utc, nb_stations, releves_min, departs, "
                    "arrivees, communes_meteo, departs_j_moins_7, statut, messages, controle_le) "
                    "VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, now()) "
                    "ON CONFLICT (heure_utc) DO UPDATE SET nb_stations = EXCLUDED.nb_stations, "
                    "releves_min = EXCLUDED.releves_min, departs = EXCLUDED.departs, "
                    "arrivees = EXCLUDED.arrivees, communes_meteo = EXCLUDED.communes_meteo, "
                    "departs_j_moins_7 = EXCLUDED.departs_j_moins_7, statut = EXCLUDED.statut, "
                    "messages = EXCLUDED.messages, controle_le = now()",
                    (hp, nb, releves_min, dep, arr, communes_meteo, dep_j7, statut, messages))
            conn.commit()
        except Exception:
            conn.rollback()
            raise
        finally:
            conn.close()

        print(f"{h:%Y-%m-%d %H}h UTC : statut {statut}" + (f" ({messages})" if messages else ""))
        if erreurs:
            raise ValueError(f"Contrôle qualité en erreur : {messages}")
        return {"statut": statut, "messages": messages}

    nettoyage = nettoyer_velib()
    attendre_releves() >> nettoyage
    departs = calculer_departs(nettoyage)
    dimensions = charger_dimensions()
    faits = charger_faits(departs)
    dimensions >> faits
    controler_heure(faits)


orion_etl_horaire()