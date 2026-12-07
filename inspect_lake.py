"""Повторное чтение обеих версий из существующего каталога SQLite."""
import argparse
import json
from pathlib import Path
from pyiceberg.catalog import load_catalog

p=argparse.ArgumentParser()
p.add_argument('run_directory',help='Например runs/20261208-123456-123456')
a=p.parse_args()
lake=Path(a.run_directory).resolve()/'lake'
if not (lake/'catalog.db').is_file():
    p.error('catalog.db не найден')
cat=load_catalog('local',type='sql',uri=f'sqlite:///{(lake/"catalog.db").as_posix()}',warehouse=(lake/'warehouse').as_uri())
t=cat.load_table('gold.skill_stacks')
old_id=t.metadata.refs['hw3'].snapshot_id
old=t.scan(snapshot_id=old_id).to_arrow().to_pylist()
new=t.scan().to_arrow().to_pylist()
print('hw3:',old_id,'current:',t.current_snapshot().snapshot_id)
print(json.dumps([{'id':s.snapshot_id,'parent':s.parent_snapshot_id,'timestamp_ms':s.timestamp_ms} for s in t.snapshots()],indent=2))
for k in (1,2,3):
    a=[r for r in old if r['k']==k]; b=[r for r in new if r['k']==k]
    print(k,'stacks:',len(a),len(b),'medians:',sum(r['median_net_rub'] is not None for r in a),sum(r['median_net_rub'] is not None for r in b))
    for r in sorted(b,key=lambda r:(-r['vacancy_count'],r['skills']))[:10]:
        print(r['skills'],r['vacancy_count'],r['salary_n'],r['median_net_rub'])
