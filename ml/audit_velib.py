"""Audit TP4B adapté à ORION Vélib' (copie de audit_cloud.py).
Changements : script train_velib_v1.py, jeu velib_dataset.csv, version v1-velib, incident sur la colonne departs.
"""
import argparse,csv,hashlib,json,subprocess,sys,datetime
from pathlib import Path
P=Path(__file__).resolve().parent

def sha(path):return hashlib.sha256(Path(path).read_bytes()).hexdigest()
def run_train(file):
 p=subprocess.run([sys.executable,str(P/'train_velib_v1.py'),str(file)],cwd=P,capture_output=True,text=True)
 return p

def main():
 ap=argparse.ArgumentParser();ap.add_argument('action',choices=['audit','reproduce','incident','restore']);ap.add_argument('--input',default='velib_dataset.csv');a=ap.parse_args();inp=P/a.input
 if a.action=='audit':
  model=P/'outputs/model.json';metrics=P/'outputs/metrics.json'
  if not model.exists() or not metrics.exists():sys.exit('ERREUR: exécutez python3 train_velib_v1.py velib_dataset.csv')
  m=json.loads(metrics.read_text());mod=json.loads(model.read_text());checks={'input_sha256_matches':m['sha256_input']==sha(inp),'model_v1':mod.get('version')=='v1-velib','valid_mae':isinstance(m.get('mae_v1'),(int,float)) and m['mae_v1']>=0,'temporal_split':bool(m.get('split_date')),'validation_rows':m.get('validation_rows',0)>=5}
  print(json.dumps({'checks':checks,'metrics':m,'model_sha256':sha(model),'metrics_sha256':sha(metrics)},indent=2));sys.exit(0 if all(checks.values()) else 2)
 if a.action=='reproduce':
  r=run_train(inp)
  if r.returncode:sys.exit(r.stderr or r.stdout)
  one=sha(P/'outputs/model.json');two_metrics=sha(P/'outputs/metrics.json');r=run_train(inp)
  if r.returncode:sys.exit(r.stderr or r.stdout)
  result={'same_model':one==sha(P/'outputs/model.json'),'same_metrics':two_metrics==sha(P/'outputs/metrics.json'),'model_sha256':one,'metrics_sha256':two_metrics}
  print(json.dumps(result,indent=2));sys.exit(0 if all([result['same_model'],result['same_metrics']]) else 2)
 if a.action=='incident':
  rows=list(csv.DictReader(inp.open(newline='',encoding='utf-8-sig')));fields=list(rows[0]);rows[0]['departs']='-9';out=P/'incident_departs_negatif.csv'
  with out.open('w',newline='',encoding='utf8') as f:
   w=csv.DictWriter(f,fieldnames=fields);w.writeheader();w.writerows(rows)
  r=run_train(out);print('Code retour:',r.returncode);print((r.stdout+r.stderr).strip());print('Fichier incident:',out.name)
  if r.returncode==0:sys.exit('ERREUR: incident non détecté')
  print('Incident correctement rejeté. Ne pas entraîner sur ce CSV.');return
 if a.action=='restore':
  r=run_train(inp);print(r.stdout or r.stderr);sys.exit(r.returncode)
if __name__=='__main__':main()
