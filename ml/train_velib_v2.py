"""Entraînement V2 d'ORION Vélib' : vélos disponibles à H+1. Python standard uniquement.

Cible : velos_h_plus_1, le nombre de vélos disponibles au relevé de H+1.
Modèle : régression linéaire maison, descente de gradient (2 400 itérations, L2).
Le modèle apprend la CORRECTION de la persistance : y = velos_h + r, il prédit r.
Prédiction finale bornée entre 0 et la capacité disponible (vélos + places à H).

Usage : python3 train_velib_v2.py velib_dataset_v2.csv [taux_apprentissage] [quadratique|absolue]
"""
import csv, hashlib, json, sys, datetime
from pathlib import Path

p = Path(sys.argv[1] if len(sys.argv) > 1 else 'velib_dataset_v2.csv')
LR = float(sys.argv[2]) if len(sys.argv) > 2 else 0.015
PERTE = sys.argv[3] if len(sys.argv) > 3 else 'quadratique'  # ou 'absolue'
if PERTE not in ('quadratique', 'absolue'):
    raise SystemExit('Perte inconnue : quadratique ou absolue')
ITERATIONS, L2, TOLERANCE_CAPACITE = 2400, 0.002, 2
REQUIRED = {'station_code', 'heure_utc', 'heure_paris', 'jour_semaine', 'est_weekend', 'capacite', 'velos_h',
            'places_h', 'velos_h_moins_1', 'velos_veille_h_plus_1', 'velos_semaine_h_plus_1', 'velos_h_plus_1'}
FEATURES = ['intercept', 'remplissage_h', 'variation_1h_div10', 'pointe_matin', 'pointe_soir', 'nuit',
            'weekend', 'remplissage_x_pointe_matin', 'remplissage_x_pointe_soir', 'capacite_dispo_div40']

# ---------- 1. Contrôle des données : règles métier Vélib' (fail-fast) ----------
with p.open(newline='', encoding='utf-8-sig') as f:
    reader = csv.DictReader(f)
    if not REQUIRED.issubset(reader.fieldnames or []):
        raise SystemExit('Colonnes manquantes: ' + str(REQUIRED - set(reader.fieldnames or [])))
    rows = list(reader)
if len(rows) < 30:
    raise SystemExit('Minimum 30 lignes valides requis')

def entier(v, nom):
    if v is None or v.strip() == '' or float(v) != int(float(v)):
        raise ValueError(f'{nom} absent ou non entier')
    return int(float(v))

def optionnel(v):
    return None if v is None or v.strip() == '' else entier(v, 'historique')

seen, data = set(), []
for n, r in enumerate(rows, 2):
    try:
        code = r['station_code'].strip()
        if not code:
            raise ValueError('station inconnue (code vide)')
        t = datetime.datetime.fromisoformat(r['heure_utc'].replace('Z', '+00:00'))
        if (code, t) in seen:
            raise ValueError('observation dupliquée')
        h, jour, we = entier(r['heure_paris'], 'heure'), entier(r['jour_semaine'], 'jour'), entier(r['est_weekend'], 'weekend')
        cap, velos, places = entier(r['capacite'], 'capacite'), entier(r['velos_h'], 'velos_h'), entier(r['places_h'], 'places_h')
        prec, y = entier(r['velos_h_moins_1'], 'velos_h_moins_1'), entier(r['velos_h_plus_1'], 'velos_h_plus_1')
        veille, semaine = optionnel(r['velos_veille_h_plus_1']), optionnel(r['velos_semaine_h_plus_1'])
        if not 0 <= h <= 23 or not 0 <= jour <= 6 or we != int(jour >= 5):
            raise ValueError('date ou heure invalide')
        if cap <= 0:
            raise ValueError('station inconnue (capacité absente)')
        if min(velos, places, prec, y) < 0 or (veille is not None and veille < 0) or (semaine is not None and semaine < 0):
            raise ValueError('nombre de vélos ou de places négatif')
        if velos + places > cap + TOLERANCE_CAPACITE:
            raise ValueError('vélos + places supérieur à la capacité de la station')
        if max(prec, y) > cap + TOLERANCE_CAPACITE:
            raise ValueError('disponibilité supérieure à la capacité de la station')
        # Situation légitime acceptée : vélos + places < capacité (bornes hors service).
        seen.add((code, t))
        dispo = velos + places
        rempl = velos / dispo if dispo else 0.0
        pm, ps, nuit = float(h in (7, 8, 9)), float(h in (17, 18, 19)), float(h <= 5)
        x = [1., rempl, (velos - prec) / 10, pm, ps, nuit, float(we), rempl * pm, rempl * ps, dispo / 40]
        data.append({'t': t, 'code': code, 'h': h, 'cap': cap, 'dispo': dispo, 'velos': velos, 'places': places,
                     'veille': veille, 'semaine': semaine, 'x': x, 'y': y})
    except Exception as e:
        raise SystemExit(f'Ligne {n}: {e}')

# ---------- 2. Séparation temporelle 80/20 sur les heures distinctes ----------
heures = sorted({d['t'] for d in data})
if len(heures) < 10:
    raise SystemExit('Minimum 10 heures distinctes')
cut = heures[int(len(heures) * .8)]
train = [d for d in data if d['t'] < cut]
valid = [d for d in data if d['t'] >= cut]
if len(train) < 20 or len(valid) < 5:
    raise SystemExit('Split temporel insuffisant')

# ---------- 3. Régression maison sur la correction r = y - velos_h ----------
k = len(FEATURES)
w = [0.] * k
for _ in range(ITERATIONS):
    grad = [0.] * k
    for d in train:
        err = sum(a * b for a, b in zip(w, d['x'])) - (d['y'] - d['velos'])
        for j in range(k):
            g = 2 * err if PERTE == 'quadratique' else (1. if err > 0 else (-1. if err < 0 else 0.))
            grad[j] += g * d['x'][j] / len(train)
    for j in range(1, k):
        grad[j] += L2 * w[j]
    for j in range(k):
        w[j] -= LR * grad[j]

def brut(d):
    return d['velos'] + sum(a * b for a, b in zip(w, d['x']))

def borne(d):
    return min(max(brut(d), 0.), float(d['dispo']))

# ---------- 4. Baselines, calculées sur le seul entraînement ----------
moy = sum(d['y'] for d in train) / len(train)
par_station, par_station_heure = {}, {}
for d in train:
    par_station.setdefault(d['code'], []).append(d['y'])
    par_station_heure.setdefault((d['code'], d['h']), []).append(d['y'])
m_station = {c: sum(v) / len(v) for c, v in par_station.items()}
m_station_heure = {c: sum(v) / len(v) for c, v in par_station_heure.items()}

def mae(rows, pred):
    return round(sum(abs(pred(d) - d['y']) for d in rows) / len(rows), 4) if rows else None

predicteurs = {
    'modele_v2_borne': borne,
    'modele_v2_brut': brut,
    'persistance': lambda d: d['velos'],
    'moyenne_globale': lambda d: moy,
    'moyenne_par_station': lambda d: m_station.get(d['code'], moy),
    'moyenne_station_heure': lambda d: m_station_heure.get((d['code'], d['h']), m_station.get(d['code'], moy)),
}
baselines = {nom: mae(valid, f) for nom, f in predicteurs.items()}
avec_veille = [d for d in valid if d['veille'] is not None]
avec_semaine = [d for d in valid if d['semaine'] is not None]
comparaisons = {
    'meme_heure_veille': {'lignes': len(avec_veille), 'mae': mae(avec_veille, lambda d: d['veille']),
                          'mae_modele_meme_lignes': mae(avec_veille, borne), 'mae_persistance_meme_lignes': mae(avec_veille, lambda d: d['velos'])},
    'meme_heure_semaine_precedente': {'lignes': len(avec_semaine), 'mae': mae(avec_semaine, lambda d: d['semaine'])},
}

# ---------- 5. Analyse métier des erreurs ----------
def groupe(cle):
    g = {}
    for d in valid:
        g.setdefault(cle(d), []).append(d)
    return {str(c): {'lignes': len(v), 'modele': mae(v, borne), 'persistance': mae(v, lambda d: d['velos'])} for c, v in sorted(g.items())}

def taille(d):
    return 'petite (<=20)' if d['cap'] <= 20 else ('moyenne (21-35)' if d['cap'] <= 35 else 'grande (>35)')

def situation(d):
    return 'presque vide (<=2 velos)' if d['velos'] <= 2 else ('presque pleine (<=2 places)' if d['places'] <= 2 else 'normale')

def alerte(pred, seuil=2):
    vp = sum(1 for d in valid if pred(d) <= seuil and d['y'] <= seuil)
    fp = sum(1 for d in valid if pred(d) <= seuil and d['y'] > seuil)
    fn = sum(1 for d in valid if pred(d) > seuil and d['y'] <= seuil)
    return {'vrais_positifs': vp, 'faux_positifs': fp, 'faux_negatifs': fn,
            'precision': round(vp / (vp + fp), 3) if vp + fp else None, 'rappel': round(vp / (vp + fn), 3) if vp + fn else None}

hors_bornes = sum(1 for d in valid if brut(d) < 0 or brut(d) > d['dispo'])
metrics = {
    'cible': 'velos_h_plus_1', 'train_rows': len(train), 'validation_rows': len(valid),
    'split_date': cut.isoformat(), 'taux_apprentissage': LR, 'perte': PERTE,
    'mae': baselines, 'comparaisons_historiques': comparaisons,
    'mae_par_heure_paris': groupe(lambda d: f"{d['h']:02d}"),
    'mae_par_taille_station': groupe(taille),
    'mae_par_situation_a_h': groupe(situation),
    'mae_si_rupture_reelle_a_h_plus_1': {'lignes': sum(1 for d in valid if d['y'] <= 2),
                                         'modele': mae([d for d in valid if d['y'] <= 2], borne),
                                         'persistance': mae([d for d in valid if d['y'] <= 2], lambda d: d['velos'])},
    'alerte_station_vide_seuil_2': {'modele': alerte(borne), 'persistance': alerte(lambda d: d['velos'])},
    'predictions_hors_bornes_avant_contrainte': hors_bornes,
    'sha256_input': hashlib.sha256(p.read_bytes()).hexdigest(),
}
Path('outputs').mkdir(exist_ok=True)
model = {'version': 'v2-velib', 'cible': 'velos_h_plus_1', 'formulation': 'velos_h + correction lineaire, bornee [0, velos_h + places_h]',
         'features': FEATURES, 'weights': w, 'taux_apprentissage': LR, 'perte': PERTE, 'split_date': cut.isoformat()}
Path('outputs/model_v2.json').write_text(json.dumps(model, indent=2), encoding='utf8')
Path('outputs/metrics_v2.json').write_text(json.dumps(metrics, indent=2, ensure_ascii=False), encoding='utf8')
resume = {k: metrics[k] for k in ('train_rows', 'validation_rows', 'split_date', 'taux_apprentissage', 'perte', 'mae', 'predictions_hors_bornes_avant_contrainte', 'sha256_input')}
print(json.dumps(resume, indent=2, ensure_ascii=False))
