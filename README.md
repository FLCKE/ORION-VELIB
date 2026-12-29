# ORION Vélib'

Pipeline de données et modèle de prévision pour les vélos en libre-service Vélib' Métropole.
Projet individuel réalisé dans le cadre du Mastère Data Engineer (Paris Ynov Campus).

Auteur : Louis-Carlos Francisco

## Objectif

Collecter la disponibilité des stations Vélib' toutes les 5 minutes, l'enrichir avec la météo,
la stocker dans un entrepôt en étoile, puis entraîner un modèle maison qui anticipe
l'activité des stations heure par heure.

## Architecture locale

| Brique | Rôle |
| --- | --- |
| Airflow 3 (Docker, CeleryExecutor) | orchestration des DAG |
| Data lake local `data/` | `raw/` (JSON GBFS compressés), `ref/` (stations, communes), `clean/` (Parquet, CSV) |
| PostgreSQL `postgres-dwh` (port 5433) | entrepôt `dwh` en schéma en étoile |
| `ml/` | export du jeu d'entraînement, régression maison, audit |

Sources : flux GBFS Vélib' (temps réel), jeu data.gouv.fr des stations (référentiel quotidien),
API Open-Meteo (prévisions et historique par commune).

## DAG

| DAG | Fréquence | Rôle |
| --- | --- | --- |
| `orion_velib_collecte` | toutes les 5 min | collecte GBFS, contrôles de fraîcheur, stockage brut |
| `orion_communes_ref` | quotidien 02:30 UTC | référentiel des stations et des communes |
| `orion_meteo_horaire` | toutes les heures | météo par commune |
| `orion_meteo_rattrapage` | manuel | historique météo sur une période |
| `orion_etl_horaire` | toutes les heures | nettoyage, calcul des départs et arrivées, chargement de l'entrepôt, contrôles qualité |

Règle de calcul des départs : somme des baisses du nombre de vélos entre deux relevés valides
consécutifs ; une variation de plus de 15 vélos en 5 minutes est traitée comme une régulation et exclue.

## Entrepôt

`sql/01_schema_etoile.sql` crée le schéma `dwh` : `fait_departs`, `dim_station`, `dim_meteo`,
`dim_date`, `predictions` et la vue `v_departs_enrichis`. `sql/02_qualite.sql` crée `qualite_heures`.

## Modèle

Régression linéaire entraînée par descente de gradient, en Python standard (sans bibliothèque de ML),
avec séparation temporelle 80/20 et comparaison à des baselines.

```bash
python3 ml/train_velib_v1.py ml/velib_dataset.csv       # entraînement V1
python3 ml/audit_velib.py audit                          # audit des artefacts
python3 ml/audit_velib.py reproduce                      # reproductibilité

# V2 : vélos disponibles à H+1
python3 ml/build_dataset_v2.py data ml/velib_dataset_v2.csv 200
python3 ml/train_velib_v2.py ml/velib_dataset_v2.csv [taux] [quadratique|absolue]
python3 ml/audit_velib_v2.py audit|reproduce|incident|restore
```

## Démarrage

```bash
cp .env.example .env        # puis renseigner FERNET_KEY et DWH_PASSWORD
docker compose up -d
```

Interface Airflow : http://localhost:8080. Connexion à l'entrepôt : `AIRFLOW_CONN_ORION_DWH`.

## Travaux pratiques

| TP | Contenu | Document |
| --- | --- | --- |
| TP3 | choix du cloud, périmètre AWS, garde-fous, prévol, inventaire | `docs/tp3/` |
| TP4A | premier modèle dans AWS CloudShell, expériences A à D | `docs/tp4a/` |
| TP4B | audit, reproductibilité, incident contrôlé, restauration | `docs/tp4b/` |
| TP4A V2 | vélos disponibles à H+1, 6 baselines, analyse métier, règles Vélib' | `docs/tp4a_v2/` |
| TP4B V2 | audit, reproductibilité, 6 incidents, cas légitime, restauration du modèle V2 | `docs/tp4b_v2/` |

Contrainte : aucune dépense cloud réelle. Les TP4A et TP4B ont été exécutés dans AWS CloudShell,
sans ressource créée.

## Hors du dépôt

`.env`, `config/airflow.cfg`, `data/` et `logs/` ne sont jamais versionnés (secrets et données générées).
