# TP4A sur ORION Vélib' : mode d'emploi

Projet personnel (choix B) : prédire `departs`, le nombre de vélos empruntés à une station pendant une heure.
Script : `train_velib_v1.py`, adapté de `train_v1.py` (même méthode, Python standard uniquement).

## 1. Préparer les données (sur ton PC, dossier airflow)

1. Calculer les départs des heures déjà nettoyées (23/12 21 h -> 25/12 08 h UTC) :

       docker compose cp scripts/rattraper_etl.sh airflow-scheduler:/tmp/
       docker compose exec airflow-scheduler bash /tmp/rattraper_etl.sh 2026-12-23T21 2026-12-25T08

   Attendre que les runs soient verts dans Airflow (un à la fois, environ 1 min chacun).

2. Exporter le jeu de données (80 stations, ~3 700 lignes) :

       docker compose cp ml/export_dataset.sql postgres-dwh:/tmp/export_dataset.sql
       docker compose exec postgres-dwh psql -U orion -d orion -f /tmp/export_dataset.sql
       docker compose cp postgres-dwh:/tmp/velib_dataset.csv ml/velib_dataset.csv

3. Contrôler : `ml/velib_dataset.csv` doit avoir les 11 colonnes ci-dessous et plusieurs milliers de lignes.

| Colonne | Signification | Connue quand ? |
|---|---|---|
| station_code | identifiant de station (pas une grandeur : non utilisé comme feature) | toujours |
| heure_utc | heure prédite (UTC) | sert au split temporel |
| heure_paris | heure locale 0-23 | à l'avance |
| est_weekend | 1 samedi/dimanche | à l'avance |
| capacite | nombre de bornes | à l'avance |
| temperature, precipitation, vent | météo de l'heure (observée ; en production : prévision) | voir expérience B |
| departs_h_moins_1 | départs de l'heure précédente | au début de l'heure |
| velos_moyens_h_moins_1 | vélos présents en moyenne l'heure précédente | au début de l'heure |
| departs | CIBLE | après l'heure |

## 2. AWS CloudShell

    aws sts get-caller-identity --output json
    python3 --version
    pwd
    ls -la

Actions > Upload file : `train_velib_v1.py` et `velib_dataset.csv`.

    ls -lh
    python3 -m py_compile train_velib_v1.py
    head -n 4 velib_dataset.csv
    wc -l velib_dataset.csv
    sha256sum velib_dataset.csv
    python3 train_velib_v1.py velib_dataset.csv      # ~15 s
    cat outputs/metrics.json
    cat outputs/model.json
    sha256sum velib_dataset.csv outputs/model.json outputs/metrics.json
    ls -lh outputs/

## 3. Expériences

### 7.0 Référence

    mkdir -p experiences
    cp train_velib_v1.py experiences/train_reference.py
    python3 train_velib_v1.py velib_dataset.csv
    cp outputs/metrics.json experiences/metrics_reference.json
    cp outputs/model.json experiences/model_reference.json

### 7.1 A : taux d'apprentissage (0,001 / 0,015 / 0,05)

    python3 - <<'PY'
    from pathlib import Path
    s = Path('train_velib_v1.py').read_text()
    assert 'w[j]-=.015*grad[j]' in s
    for name, rate in [('petit','0.001'), ('grand','0.05')]:
        Path(f'experiences/train_{name}.py').write_text(s.replace('w[j]-=.015*grad[j]', f'w[j]-={rate}*grad[j]'))
    PY
    python3 experiences/train_petit.py velib_dataset.csv
    cp outputs/metrics.json experiences/metrics_petit.json
    python3 experiences/train_grand.py velib_dataset.csv
    cp outputs/metrics.json experiences/metrics_grand.json

### 7.2 B : retirer la météo (température et pluie)

Question de fuite : la météo OBSERVÉE de l'heure n'est connue qu'après l'heure ; en production il faudrait la prévision.

    python3 - <<'PY'
    from pathlib import Path
    s = Path('train_velib_v1.py').read_text()
    changes = {
     'x=[1.,lag/10,velos/20,float(h in (8,9,17,18,19)),float(h<=5),float(we),temp/20,pluie,cap/40]':
     'x=[1.,lag/10,velos/20,float(h in (8,9,17,18,19)),float(h<=5),float(we),cap/40]',
     'w=[0.]*9':'w=[0.]*7', 'grad=[0.]*9':'grad=[0.]*7', 'range(9)':'range(7)', 'range(1,9)':'range(1,7)',
     "'temperature_div20','precipitation_mm',":'',
    }
    for old, new in changes.items():
        assert old in s, f'Texte introuvable : {old}'
        s = s.replace(old, new)
    Path('experiences/train_sans_meteo.py').write_text(s)
    PY
    python3 experiences/train_sans_meteo.py velib_dataset.csv
    cp outputs/metrics.json experiences/metrics_sans_meteo.json
    cp outputs/model.json experiences/model_sans_meteo.json

### 7.3 C : donnée invalide (départs négatifs)

    python3 - <<'PY'
    import csv
    with open('velib_dataset.csv', newline='', encoding='utf-8-sig') as f:
        rows = list(csv.DictReader(f)); fields = list(rows[0].keys())
    rows[0]['departs'] = '-3'
    with open('experiences/input_invalide.csv', 'w', newline='', encoding='utf-8') as f:
        w = csv.DictWriter(f, fieldnames=fields); w.writeheader(); w.writerows(rows)
    PY
    python3 train_velib_v1.py experiences/input_invalide.csv     # erreur ATTENDUE : Ligne 2
    python3 train_velib_v1.py velib_dataset.csv                  # restauration
    cat outputs/metrics.json

### 7.4 D : autres baselines (par station, persistance)

    python3 - <<'PY'
    import csv, collections
    with open('velib_dataset.csv', newline='', encoding='utf-8-sig') as f: rows = list(csv.DictReader(f))
    heures = sorted({r['heure_utc'] for r in rows}); cut = heures[int(len(heures)*0.8)]
    train = [r for r in rows if r['heure_utc'] < cut]; valid = [r for r in rows if r['heure_utc'] >= cut]
    moy = sum(float(r['departs']) for r in train) / len(train)
    par_station = collections.defaultdict(list)
    for r in train: par_station[r['station_code']].append(float(r['departs']))
    moy_station = {k: sum(v)/len(v) for k, v in par_station.items()}
    mae = lambda pred: sum(abs(pred(r) - float(r['departs'])) for r in valid) / len(valid)
    print('Split :', cut)
    print('MAE baseline moyenne globale :', round(mae(lambda r: moy), 4))
    print('MAE baseline moyenne par station :', round(mae(lambda r: moy_station.get(r['station_code'], moy)), 4))
    print('MAE baseline persistance (heure précédente) :', round(mae(lambda r: float(r['departs_h_moins_1'])), 4))
    PY

### Comparatif

    python3 - <<'PY'
    import json; from pathlib import Path
    for n in ['reference', 'petit', 'grand', 'sans_meteo']:
        p = Path(f'experiences/metrics_{n}.json')
        if p.exists():
            m = json.loads(p.read_text()); print(n, 'MAE V1 =', m['mae_v1'], '| baseline =', m['mae_baseline'])
    PY

Télécharger (Actions > Download file) : outputs/*.json, experiences/*.json, le script, le CSV.
Masquer le numéro de compte et l'ARN sur les captures.
