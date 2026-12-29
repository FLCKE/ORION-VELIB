"""Entraînement V1 ORION Vélib', exécutable sur AWS CloudShell ; Python standard uniquement.

Adapté de train_v1.py (TP4A) au projet Vélib' :
  observation = une station x une heure (UTC)
  cible y     = departs : nombre de vélos empruntés pendant l'heure
  features    = informations connues au début de l'heure (voir FEATURES)
Même méthode que le script d'origine : contrôle qualité, split temporel 80/20,
régression linéaire par descente de gradient (2 400 itérations, L2), MAE et baseline.
"""
import csv, json, hashlib, sys, datetime
from pathlib import Path
p=Path(sys.argv[1] if len(sys.argv)>1 else 'velib_dataset.csv')
required={'station_code','heure_utc','heure_paris','est_weekend','capacite','temperature','precipitation','vent','departs_h_moins_1','velos_moyens_h_moins_1','departs'}
FEATURES=['intercept','departs_h_moins_1_div10','velos_moyens_h_moins_1_div20','heure_de_pointe','nuit','weekend','temperature_div20','precipitation_mm','capacite_div40']
with p.open(newline='',encoding='utf-8-sig') as f:
 reader=csv.DictReader(f)
 if not required.issubset(reader.fieldnames or []): raise SystemExit('Colonnes manquantes: '+str(required-set(reader.fieldnames or [])))
 rows=list(reader)
if len(rows)<30:raise SystemExit('Minimum 30 lignes valides requis')
seen=set(); data=[]
for n,r in enumerate(rows,2):
 try:
  t=datetime.datetime.fromisoformat(r['heure_utc'].replace('Z','+00:00')); key=(r['station_code'],r['heure_utc'])
  y=float(r['departs']); lag=float(r['departs_h_moins_1']); velos=float(r['velos_moyens_h_moins_1'])
  h=int(r['heure_paris']); we=int(r['est_weekend']); cap=float(r['capacite'])
  temp=float(r['temperature']); pluie=float(r['precipitation'])
  if key in seen or min(y,lag,velos,cap,pluie)<0 or not 0<=h<=23 or we not in (0,1) or not -30<=temp<=50:raise ValueError('doublon ou valeur invalide')
  seen.add(key); x=[1.,lag/10,velos/20,float(h in (8,9,17,18,19)),float(h<=5),float(we),temp/20,pluie,cap/40]
  data.append((t,x,y))
 except Exception as e:raise SystemExit(f'Ligne {n}: {e}')
dates=sorted(set(t for t,_,_ in data))
if len(dates)<10:raise SystemExit('Minimum 10 heures distinctes')
cut=dates[int(len(dates)*.8)]
train=[(x,y) for t,x,y in data if t<cut]; valid=[(x,y) for t,x,y in data if t>=cut]
if len(train)<20 or len(valid)<5:raise SystemExit('Split temporel insuffisant')
w=[0.]*9
for _ in range(2400):
 grad=[0.]*9
 for x,y in train:
  err=sum(a*b for a,b in zip(w,x))-y
  for j in range(9):grad[j]+=2*err*x[j]/len(train)
 for j in range(1,9):grad[j]+=.002*w[j]
 for j in range(9):w[j]-=.015*grad[j]
mae=lambda dataset,pred:sum(abs(pred(x)-y) for x,y in dataset)/len(dataset)
model_mae=mae(valid,lambda x:sum(a*b for a,b in zip(w,x)))
mean=sum(y for _,y in train)/len(train)
baseline_mae=mae(valid,lambda x:mean)
Path('outputs').mkdir(exist_ok=True)
model={'version':'v1-velib','target':'departs','features':FEATURES,'weights':w,'split_date':cut.isoformat()}
metrics={'train_rows':len(train),'validation_rows':len(valid),'mae_v1':round(model_mae,4),'mae_baseline':round(baseline_mae,4),'split_date':cut.isoformat(),'sha256_input':hashlib.sha256(p.read_bytes()).hexdigest()}
Path('outputs/model.json').write_text(json.dumps(model,indent=2),encoding='utf8')
Path('outputs/metrics.json').write_text(json.dumps(metrics,indent=2),encoding='utf8')
print(json.dumps(metrics,indent=2))
