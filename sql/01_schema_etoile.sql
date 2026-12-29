-- =====================================================================
-- ORION Vélib' : entrepôt en schéma en étoile (PostgreSQL)
-- Exécuté automatiquement au PREMIER démarrage du conteneur postgres-dwh.
-- Convention : tous les horodatages en UTC (timestamptz).
-- =====================================================================

CREATE SCHEMA IF NOT EXISTS dwh;
SET search_path TO dwh;

-- ---------------------------------------------------------------------
-- Dimension station : une ligne par station (source : ref/stations.csv)
-- ---------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS dim_station (
    station_code   TEXT PRIMARY KEY,               -- stationCode du GBFS = Identifiant station
    nom            TEXT NOT NULL,
    commune        TEXT NOT NULL,                  -- clé de jointure avec la météo
    latitude       DOUBLE PRECISION NOT NULL,
    longitude      DOUBLE PRECISION NOT NULL,
    capacite       INTEGER CHECK (capacite >= 0),
    maj_le         TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS idx_dim_station_commune ON dim_station (commune);

-- ---------------------------------------------------------------------
-- Dimension date : une ligne par jour (calendrier de Paris)
-- Pré-remplie ici pour 2026-2028 : aucune source externe nécessaire.
-- ---------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS dim_date (
    date_paris     DATE PRIMARY KEY,
    annee          SMALLINT NOT NULL,
    mois           SMALLINT NOT NULL,
    jour           SMALLINT NOT NULL,
    jour_semaine   SMALLINT NOT NULL,              -- 1 = lundi ... 7 = dimanche (ISO)
    nom_jour       TEXT NOT NULL,
    est_weekend    BOOLEAN NOT NULL
);

INSERT INTO dim_date
SELECT d::date,
       EXTRACT(YEAR   FROM d)::smallint,
       EXTRACT(MONTH  FROM d)::smallint,
       EXTRACT(DAY    FROM d)::smallint,
       EXTRACT(ISODOW FROM d)::smallint,
       (ARRAY['lundi','mardi','mercredi','jeudi','vendredi','samedi','dimanche'])[EXTRACT(ISODOW FROM d)],
       EXTRACT(ISODOW FROM d) IN (6, 7)
FROM generate_series('2026-01-01'::date, '2028-12-31'::date, interval '1 day') AS d
ON CONFLICT (date_paris) DO NOTHING;

-- ---------------------------------------------------------------------
-- Dimension météo : une ligne par commune et par heure (UTC)
-- On garde la valeur la plus récente (l'observé remplace la prévision).
-- ---------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS dim_meteo (
    commune        TEXT NOT NULL,
    heure_utc      TIMESTAMPTZ NOT NULL,
    temperature    REAL,
    precipitation  REAL CHECK (precipitation >= 0),
    vent           REAL CHECK (vent >= 0),
    est_prevision  BOOLEAN NOT NULL,
    ingested_at    TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (commune, heure_utc)
);
CREATE INDEX IF NOT EXISTS idx_dim_meteo_heure ON dim_meteo (heure_utc);

-- ---------------------------------------------------------------------
-- Table de faits : départs par station et par heure (UTC)
-- ---------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS fait_departs (
    station_code   TEXT NOT NULL REFERENCES dim_station (station_code),
    heure_utc      TIMESTAMPTZ NOT NULL,
    date_paris     DATE NOT NULL REFERENCES dim_date (date_paris),
    heure_paris    SMALLINT NOT NULL CHECK (heure_paris BETWEEN 0 AND 23),
    departs        INTEGER NOT NULL CHECK (departs >= 0),   -- somme des baisses entre relevés
    arrivees       INTEGER NOT NULL CHECK (arrivees >= 0),  -- somme des hausses entre relevés
    velos_moyens   REAL,
    nb_releves     SMALLINT NOT NULL,
    charge_le      TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (station_code, heure_utc)                   -- garantit l'idempotence (upsert)
);
CREATE INDEX IF NOT EXISTS idx_fait_departs_heure ON fait_departs (heure_utc);

-- ---------------------------------------------------------------------
-- Prédictions du modèle (remplie plus tard par le job de prédiction)
-- ---------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS predictions (
    station_code     TEXT NOT NULL REFERENCES dim_station (station_code),
    heure_utc        TIMESTAMPTZ NOT NULL,                 -- heure prédite
    departs_predits  REAL NOT NULL CHECK (departs_predits >= 0),
    version_modele   TEXT NOT NULL,
    cree_le          TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (station_code, heure_utc, version_modele)
);

-- ---------------------------------------------------------------------
-- Vue pratique pour Power BI et l'entraînement : faits + dimensions
-- ---------------------------------------------------------------------
CREATE OR REPLACE VIEW v_departs_enrichis AS
SELECT f.station_code, s.nom, s.commune, s.latitude, s.longitude, s.capacite,
       f.heure_utc, f.date_paris, f.heure_paris,
       d.jour_semaine, d.nom_jour, d.est_weekend,
       m.temperature, m.precipitation, m.vent,
       f.departs, f.arrivees, f.velos_moyens, f.nb_releves
FROM fait_departs f
JOIN dim_station s ON s.station_code = f.station_code
JOIN dim_date    d ON d.date_paris   = f.date_paris
LEFT JOIN dim_meteo m ON m.commune = s.commune AND m.heure_utc = f.heure_utc;
