"""Construit le jeu d'entraînement V2 d'ORION Vélib' : vélos disponibles à H+1.

Une ligne = une station x une heure H (UTC). Les variables sont connues à H ;
la cible est le nombre de vélos disponibles au relevé de H+1.
Source : relevés GBFS bruts toutes les 5 minutes (data/raw/velib/status) et
référentiel des stations (data/ref/stations.csv). Python standard uniquement.

Usage : python3 ml/build_dataset_v2.py [dossier_data] [sortie.csv] [nb_stations]
"""
import csv, gzip, hashlib, json, sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

DATA = Path(sys.argv[1] if len(sys.argv) > 1 else 'data')
OUT = Path(sys.argv[2] if len(sys.argv) > 2 else 'ml/velib_dataset_v2.csv')
NB_STATIONS = int(sys.argv[3]) if len(sys.argv) > 3 else 200
TOLERANCE_MIN = 10  # un relevé à H doit être à moins de 10 min de l'heure pile

# 1. Référentiel : capacité théorique et échantillon stable de stations
ref = {}
with (DATA / 'ref/stations.csv').open(encoding='utf-8-sig', newline='') as f:
    for r in csv.DictReader(f, delimiter=';'):
        ref[r['station_code']] = {'commune': r['commune'], 'capacite': int(float(r['capacite']))}
echantillon = set(sorted(ref, key=lambda c: hashlib.md5(c.encode()).hexdigest())[:NB_STATIONS])

# 2. Un relevé par heure pile : le fichier le plus proche de hh:00
fichiers = {}
for p in (DATA / 'raw/velib/status').glob('date=*/heure=*/status_*.json.gz'):
    t = datetime.strptime(p.name[7:20], '%Y%m%d_%H%M').replace(tzinfo=timezone.utc)
    h = (t + timedelta(minutes=30)).replace(minute=0, second=0)
    ecart = abs((t - h).total_seconds()) / 60
    if ecart <= TOLERANCE_MIN and (h not in fichiers or ecart < fichiers[h][0]):
        fichiers[h] = (ecart, p)

etat = {}  # (station, heure) -> relevé
for h, (_, p) in sorted(fichiers.items()):
    for s in json.load(gzip.open(p))['data']['stations']:
        code = str(s.get('stationCode'))
        if code in echantillon:
            etat[(code, h)] = s

def releve(code, h):
    s = etat.get((code, h))
    if s is None:
        return None
    return {'velos': s['num_bikes_available'], 'places': s['num_docks_available'],
            'en_service': int(s['is_installed'] == 1 and s['is_renting'] == 1 and s['is_returning'] == 1)}

# 3. Lignes : variables à H, cible à H+1, historiques à H+1-24 h et H+1-168 h
colonnes = ['station_code', 'heure_utc', 'heure_paris', 'jour_semaine', 'est_weekend', 'capacite',
            'velos_h', 'places_h', 'velos_h_moins_1', 'velos_veille_h_plus_1', 'velos_semaine_h_plus_1',
            'en_service', 'velos_h_plus_1']
lignes, exclues = [], {'releve_manquant': 0, 'station_fermee': 0}
for (code, h) in sorted(etat):
    x, prec, cible = releve(code, h), releve(code, h - timedelta(hours=1)), releve(code, h + timedelta(hours=1))
    if prec is None or cible is None:
        exclues['releve_manquant'] += 1
        continue
    if not (x['en_service'] and cible['en_service']):
        exclues['station_fermee'] += 1   # situation métier légitime : exclue, pas une erreur
        continue
    veille, semaine = releve(code, h + timedelta(hours=1) - timedelta(days=1)), releve(code, h + timedelta(hours=1) - timedelta(days=7))
    hp = h + timedelta(hours=1)  # Paris = UTC+1 en hiver
    lignes.append([code, h.strftime('%Y-%m-%dT%H:00:00Z'), hp.hour, hp.weekday(), int(hp.weekday() >= 5),
                   ref[code]['capacite'], x['velos'], x['places'], prec['velos'],
                   veille['velos'] if veille else '', semaine['velos'] if semaine else '',
                   x['en_service'], cible['velos']])

OUT.parent.mkdir(parents=True, exist_ok=True)
with OUT.open('w', newline='', encoding='utf-8') as f:
    w = csv.writer(f, lineterminator='\n'); w.writerow(colonnes); w.writerows(lignes)
heures = sorted({l[1] for l in lignes})
print(json.dumps({'lignes': len(lignes), 'stations': len({l[0] for l in lignes}), 'heures': len(heures),
                  'premiere_heure': heures[0] if heures else None, 'derniere_heure': heures[-1] if heures else None,
                  'heures_pile_disponibles': len(fichiers), 'exclues': exclues,
                  'avec_veille': sum(1 for l in lignes if l[9] != ''), 'avec_semaine': sum(1 for l in lignes if l[10] != ''),
                  'sha256': hashlib.sha256(OUT.read_bytes()).hexdigest()}, indent=2))
