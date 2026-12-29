# diag_gbfs.py
import time, requests
from datetime import datetime, timezone

URL = "https://velib-metropole-opendata.smovengo.cloud/opendata/Velib_Metropole/station_status.json"

def lire():
    j = requests.get(URL, timeout=60).json()
    st = j["data"]["stations"]
    return j, {s.get("stationCode", s["station_id"]): s["num_bikes_available"] for s in st}, st

maintenant = datetime.now(timezone.utc)
print("Heure du conteneur (UTC) :", maintenant)

j1, v1, st = lire()
print("Champs de premier niveau :", {k: v for k, v in j1.items() if k != "data"})
ages = sorted((maintenant.timestamp() - s.get("last_reported", 0)) / 60 for s in st)
print(f"Âge de last_reported (min) : plus récent {ages[0]:.1f}, médiane {ages[len(ages)//2]:.1f}")
print("Stations actualisées depuis moins de 10 min :", sum(a < 10 for a in ages), "sur", len(ages))

time.sleep(60)
_, v2, _ = lire()
print("Stations dont le nombre de vélos a changé en 1 min :", sum(v1[k] != v2.get(k) for k in v1))