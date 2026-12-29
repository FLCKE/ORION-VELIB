-- ORION Vélib' : export du jeu de données du TP4A (régression V1).
-- Une ligne = une station x une heure, avec ce qui est connu AVANT cette heure
-- (départs et vélos de l'heure précédente) et la cible : les départs de l'heure.
-- Échantillon fixe de 80 stations (tirage reproductible par md5) pour que
-- l'entraînement en Python standard reste rapide dans CloudShell.
COPY (
  WITH echantillon AS (
    SELECT station_code FROM dwh.dim_station ORDER BY md5(station_code) LIMIT 80
  ),
  base AS (
    SELECT f.station_code, f.heure_utc, f.heure_paris, d.est_weekend, s.capacite,
           m.temperature, m.precipitation, m.vent, f.departs,
           LAG(f.departs)      OVER w AS departs_h_moins_1,
           LAG(f.velos_moyens) OVER w AS velos_moyens_h_moins_1,
           LAG(f.heure_utc)    OVER w AS heure_precedente
    FROM dwh.fait_departs f
    JOIN echantillon e  ON e.station_code = f.station_code
    JOIN dwh.dim_station s ON s.station_code = f.station_code
    JOIN dwh.dim_date d    ON d.date_paris = f.date_paris
    LEFT JOIN dwh.dim_meteo m ON m.commune = s.commune AND m.heure_utc = f.heure_utc
    WINDOW w AS (PARTITION BY f.station_code ORDER BY f.heure_utc)
  )
  SELECT station_code,
         to_char(heure_utc AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24":00:00Z"') AS heure_utc,
         heure_paris, est_weekend::int AS est_weekend, capacite,
         temperature, precipitation, vent,
         departs_h_moins_1, round(velos_moyens_h_moins_1::numeric, 2) AS velos_moyens_h_moins_1,
         departs
  FROM base
  WHERE heure_precedente = heure_utc - interval '1 hour'   -- heure précédente réellement présente
    AND temperature IS NOT NULL
  ORDER BY heure_utc, station_code
) TO '/tmp/velib_dataset.csv' WITH (FORMAT csv, HEADER);
