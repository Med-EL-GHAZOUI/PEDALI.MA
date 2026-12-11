"""Retrouve les evenements du fichier historique absents du Silver (ecartes par le watermark) et mesure leur retard.

Le fichier est range par heure d'arrivee : le retard d'une ligne = plus grand event_time deja lu - son event_time.
Usage (Jupyter) : python tests/find_late_dropped.py
"""
import json
import sys
from datetime import datetime

sys.path.insert(0, "/home/jovyan/work/pipeline")
from pedali_spark import get_spark

spark = get_spark("pedali-late-dropped")
spark.sparkContext.setLogLevel("ERROR")
silver = {(r.trip_id, r.status) for r in spark.read.parquet("s3a://lake/silver/trips_clean").select("trip_id", "status").collect()}
print(f"Silver : {len(silver)} couples (trip_id, status)")
seen, newest = set(), None
with open("/home/jovyan/work/data/trips_history.jsonl", encoding="utf8") as f:
    for line_no, line in enumerate(f, 1):
        e = json.loads(line)
        t = datetime.strptime(e["event_time"], "%Y-%m-%dT%H:%M:%SZ")
        key = (e["trip_id"], e["status"])
        if key not in silver and key not in seen:
            print(f"ecarte : ligne {line_no} {e['trip_id']} {e['status']} {e['city']} event_time={t} ; plus recent deja lu={newest} ; "
                  f"retard={(newest - t).total_seconds() / 60:.1f} min")
        seen.add(key)
        newest = t if newest is None else max(newest, t)
print(f"fichier : {len(seen)} couples uniques")
spark.stop()
