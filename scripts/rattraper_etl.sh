#!/bin/bash
# Relance l'ETL horaire pour chaque heure UTC entre deux bornes incluses (format AAAA-MM-JJTHH).
# À lancer DANS le conteneur Airflow :
#   docker compose cp scripts/rattraper_etl.sh airflow-scheduler:/tmp/
#   docker compose exec airflow-scheduler bash /tmp/rattraper_etl.sh 2026-12-23T21 2026-12-25T08
debut=${1:?heure de début AAAA-MM-JJTHH}; fin=${2:?heure de fin AAAA-MM-JJTHH}
h=$(date -u -d "${debut/T/ }:00" +%s); f=$(date -u -d "${fin/T/ }:00" +%s)
while [ "$h" -le "$f" ]; do
  H=$(date -u -d "@$h" +%Y-%m-%dT%H)
  airflow dags trigger orion_etl_horaire --conf "{\"heure_utc\": \"$H\"}" > /dev/null && echo "ETL déclenché pour $H"
  h=$((h + 3600))
done
