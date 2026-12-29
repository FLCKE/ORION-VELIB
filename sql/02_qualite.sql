-- ORION Vélib' : journal de qualité, une ligne par heure traitée par l'ETL.
-- La tâche controler_heure crée aussi cette table si elle n'existe pas.
CREATE TABLE IF NOT EXISTS dwh.qualite_heures (
    heure_utc        TIMESTAMPTZ PRIMARY KEY,
    nb_stations      INTEGER NOT NULL,
    releves_min      SMALLINT NOT NULL,
    departs          INTEGER NOT NULL,
    arrivees         INTEGER NOT NULL,
    communes_meteo   SMALLINT NOT NULL,
    departs_j_moins_7 INTEGER,
    statut           TEXT NOT NULL CHECK (statut IN ('ok', 'alerte', 'erreur')),
    messages         TEXT,
    controle_le      TIMESTAMPTZ NOT NULL DEFAULT now()
);
