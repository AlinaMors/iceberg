"""Независимая сверка с сохранёнными результатами ДЗ3 (без Spark)."""
import ast
import csv
import itertools
import json
import statistics
from collections import Counter, defaultdict
from pathlib import Path

PATTERN = r'(^|[^a-zа-яё])(android|ios|flutter|mobile|мобильн[а-яё]*)([^a-zа-яё]|$)|react\s+native|kotlin\s+multiplatform'
ROLE = 'Программист, разработчик'


def load_reference(folder):
    folder = Path(folder)
    counts = {}
    salaries = defaultdict(list)
    selected = 0
    for k in (1, 2, 3):
        with (folder / f'counts_{k}.csv').open(encoding='utf-8-sig', newline='') as f:
            for row in csv.DictReader(f):
                counts[tuple(json.loads(row['skills']))] = int(row['count'])
    with (folder / 'selected_vacancies.csv').open(encoding='utf-8-sig', newline='') as f:
        for row in csv.DictReader(f):
            selected += 1
            if not row['salary']:
                continue
            skills = sorted(set(ast.literal_eval(row['skills'])))
            for k in (1, 2, 3):
                for stack in itertools.combinations(skills, k):
                    salaries[stack].append(float(row['salary']))
    return counts, salaries, selected


def median(values, threshold):
    return statistics.median(values) if len(values) >= threshold else None


def check_source(source, folder, out):
    import re
    import hashlib
    csv.field_size_limit(100_000_000)
    counts, salaries, selected = load_reference(folder)
    actual = Counter()
    observed = defaultdict(list)
    total = matched = with_skills = salary_n = 0
    months = Counter()
    sha = hashlib.sha256()
    with open(source, 'rb') as f:
        for chunk in iter(lambda: f.read(1024 * 1024), b''):
            sha.update(chunk)
    with open(source, encoding='utf-8-sig', newline='') as f:
        for row in csv.DictReader(f):
            total += 1
            months[row['published_at'][:7]] += 1
            if row['role'] != ROLE or not re.search(PATTERN, row['name'].lower()):
                continue
            matched += 1
            skills = sorted({s.strip().lower() for s in row['key_skills'].split(';') if s.strip()})
            with_skills += bool(skills)
            lo = float(row['salary_from']) if row['salary_from'] else None
            hi = float(row['salary_to']) if row['salary_to'] else None
            salary = None
            if (row['currency'] == 'RUR' and row['gross'] == 'false' and
                (lo is None or lo > 0) and (hi is None or hi > 0) and
                (lo is None or hi is None or lo <= hi)):
                salary = (lo + hi) / 2 if lo is not None and hi is not None else (lo if lo is not None else hi)
            salary_n += salary is not None
            for k in (1, 2, 3):
                for stack in itertools.combinations(skills, k):
                    actual[stack] += 1
                    if salary is not None:
                        observed[stack].append(salary)
    rows = []
    for k in (1, 2, 3):
        keys = {s for s in actual.keys() | counts.keys() if len(s) == k}
        top = sorted(keys, key=lambda s: (-counts.get(s, 0), s))[:10]
        rows.append(dict(k=k, unique=sum(len(s)==k for s in actual), occurrences=sum(n for s,n in actual.items() if len(s)==k),
                         frequency_mismatches=sum(actual[s]!=counts.get(s,0) for s in keys),
                         salary_mismatches=sum(sorted(observed[s])!=sorted(salaries[s]) for s in keys),
                         top10=[dict(skills=list(s), count=actual[s], salary_n=len(observed[s]), median30=median(observed[s],30), median10=median(observed[s],10)) for s in top],
                         median30_count=sum(len(observed[s])>=30 for s in keys), median10_count=sum(len(observed[s])>=10 for s in keys)))
    result = dict(method='Python standard library; independent reference, NOT Spark/Iceberg', sha256=sha.hexdigest(), total=total,
                  selected=matched, with_skills=with_skills, comparable_hw3=salary_n, months=dict(sorted(months.items())),
                  reference_selected=selected, stacks=rows)
    Path(out).write_text(json.dumps(result, ensure_ascii=False, indent=2), encoding='utf-8')
    assert matched == selected and all(r['frequency_mismatches']==r['salary_mismatches']==0 for r in rows)
    return result


if __name__ == '__main__':
    import argparse
    p = argparse.ArgumentParser()
    p.add_argument('--csv', required=True)
    p.add_argument('--out', default='reference_check.json')
    args = p.parse_args()
    check_source(args.csv, Path(__file__).parent / 'hw3_reference', args.out)
