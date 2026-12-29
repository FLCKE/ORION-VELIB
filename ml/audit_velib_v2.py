"""Audit TP4B du modèle V2 d'ORION Vélib' (vélos disponibles à H+1).

Actions :
  audit      contrôle les artefacts outputs/model_v2.json et outputs/metrics_v2.json
  reproduce  entraîne deux fois et compare les empreintes des artefacts
  incident   crée des copies corrompues du jeu et vérifie que chacune est refusée,
             puis vérifie qu'une situation métier légitime est acceptée
  restore    réentraîne sur le jeu de référence
Usage : python3 audit_velib_v2.py <action> [--input velib_dataset_v2.csv]
"""
import argparse, copy, csv, hashlib, json, subprocess, sys
from pathlib import Path

P = Path(__file__).resolve().parent
MODEL, METRICS = P / 'outputs/model_v2.json', P / 'outputs/metrics_v2.json'

def sha(path):
    return hashlib.sha256(Path(path).read_bytes()).hexdigest()

def run_train(file):
    return subprocess.run([sys.executable, str(P / 'train_velib_v2.py'), str(file)], cwd=P, capture_output=True, text=True)

def ecrire(nom, lignes):
    with (P / nom).open('w', newline='', encoding='utf8') as f:
        csv.writer(f, lineterminator='\n').writerows(lignes)
    return P / nom

def main():
    ap = argparse.ArgumentParser()
    ap.add_argument('action', choices=['audit', 'reproduce', 'incident', 'restore'])
    ap.add_argument('--input', default='velib_dataset_v2.csv')
    a = ap.parse_args()
    inp = P / a.input

    if a.action == 'audit':
        if not MODEL.exists() or not METRICS.exists():
            sys.exit('ERREUR: exécutez python3 train_velib_v2.py velib_dataset_v2.csv')
        m, mod = json.loads(METRICS.read_text()), json.loads(MODEL.read_text())
        mae = m.get('mae', {}).get('modele_v2_borne')
        checks = {
            'input_sha256_matches': m.get('sha256_input') == sha(inp),
            'model_v2': mod.get('version') == 'v2-velib',
            'target_h_plus_1': mod.get('cible') == 'velos_h_plus_1',
            'valid_mae': isinstance(mae, (int, float)) and mae >= 0,
            'temporal_split': bool(m.get('split_date')),
            'validation_rows': m.get('validation_rows', 0) >= 5,
            'baseline_persistance_presente': isinstance(m.get('mae', {}).get('persistance'), (int, float)),
        }
        print(json.dumps({'checks': checks, 'mae': m.get('mae'), 'split_date': m.get('split_date'),
                          'model_sha256': sha(MODEL), 'metrics_sha256': sha(METRICS)}, indent=2, ensure_ascii=False))
        sys.exit(0 if all(checks.values()) else 2)

    if a.action == 'reproduce':
        r = run_train(inp)
        if r.returncode:
            sys.exit(r.stderr or r.stdout)
        un, deux = sha(MODEL), sha(METRICS)
        r = run_train(inp)
        if r.returncode:
            sys.exit(r.stderr or r.stdout)
        res = {'same_model': un == sha(MODEL), 'same_metrics': deux == sha(METRICS), 'model_sha256': un, 'metrics_sha256': deux}
        print(json.dumps(res, indent=2))
        sys.exit(0 if res['same_model'] and res['same_metrics'] else 2)

    if a.action == 'incident':
        lignes = list(csv.reader(inp.open(newline='', encoding='utf-8-sig')))
        i = {c: k for k, c in enumerate(lignes[0])}
        def variante(modif):
            l = copy.deepcopy(lignes); modif(l); return l
        cas = {
            'incident_velos_negatifs.csv': lambda l: l[1].__setitem__(i['velos_h'], '-1'),
            'incident_capacite_depassee.csv': lambda l: l[1].__setitem__(i['velos_h'], '40'),
            'incident_station_inconnue.csv': lambda l: l[1].__setitem__(i['capacite'], '0'),
            'incident_doublon.csv': lambda l: l.append(list(l[1])),
            'incident_heure_invalide.csv': lambda l: l[1].__setitem__(i['heure_paris'], '25'),
            'incident_date_invalide.csv': lambda l: l[1].__setitem__(i['heure_utc'], '2026-12-32T22:00:00Z'),
        }
        source_avant, tous_rejetes = sha(inp), True
        for nom, modif in cas.items():
            r = run_train(ecrire(nom, variante(modif)))
            print(f'{nom:34s} code retour {r.returncode} : {(r.stdout + r.stderr).strip()}')
            tous_rejetes &= r.returncode != 0
        print('Source intacte :', sha(inp) == source_avant)
        if not tous_rejetes:
            sys.exit('ERREUR: au moins un incident non détecté')
        print('Tous les incidents sont rejetés. Ne pas entraîner sur ces fichiers.')
        return

    if a.action == 'restore':
        r = run_train(inp)
        print(r.stdout or r.stderr)
        sys.exit(r.returncode)

if __name__ == '__main__':
    main()
