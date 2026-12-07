"""ДЗ: локальный Iceberg + PySpark, вариант 9."""
import argparse
import csv
import json
import os
import shutil
from datetime import datetime, timezone
from pathlib import Path

os.environ.setdefault("PYICEBERG_MAX_WORKERS", "2")
import pyarrow as pa
import pyarrow.parquet as pq
from pyiceberg.catalog import load_catalog
from pyiceberg.transforms import IdentityTransform
from pyspark.sql import SparkSession, functions as F

from reference import PATTERN, ROLE, load_reference, median
from rates import load_rates

ROOT = Path(__file__).resolve().parent


def dump(path, value):
    Path(path).write_text(json.dumps(value, ensure_ascii=False, indent=2, default=str), encoding='utf-8')


def csv_out(path, rows):
    if not rows:
        return
    with Path(path).open('w', encoding='utf-8-sig', newline='') as f:
        w = csv.DictWriter(f, fieldnames=list(rows[0])); w.writeheader()
        for row in rows:
            w.writerow({k: json.dumps(v, ensure_ascii=False) if isinstance(v, list) else v for k,v in row.items()})


def export_scan(table, target, snapshot_id=None):
    """Spark получает только данные, прочитанные через каталог/снапшот Iceberg."""
    target.mkdir(parents=True, exist_ok=True)
    scan = table.scan(snapshot_id=snapshot_id)
    for i, batch in enumerate(scan.to_arrow_batch_reader()):
        pq.write_table(pa.Table.from_batches([batch]), target / f'part-{i:06}.parquet')
    if not list(target.glob('*.parquet')):
        pq.write_table(scan.to_arrow(), target / 'empty.parquet')


def bronze_load(catalog, source):
    csv.field_size_limit(100_000_000)
    with source.open(encoding='utf-8-sig', newline='') as f:
        reader = csv.DictReader(f)
        schema = pa.schema([(name, pa.string()) for name in reader.fieldnames])
        table = catalog.create_table('bronze.vacancies', schema=schema,
                                     properties={'write.format.default': 'parquet'})
        batch = []
        total = 0
        for row in reader:
            if None in row or any(v is None for v in row.values()):
                raise ValueError(f'Некорректная CSV-запись {reader.line_num}')
            batch.append(row)
            if len(batch) == 5000:
                table.append(pa.Table.from_pylist(batch, schema=schema))
                total += len(batch); batch.clear()
        if batch:
            table.append(pa.Table.from_pylist(batch, schema=schema)); total += len(batch)
    return table, total


def segment():
    return (F.col('role') == ROLE) & F.lower(F.col('name')).rlike(PATTERN)


def silver_frame(raw, spark, out, rub_only):
    selected = raw.filter(segment()).withColumn('vid', F.concat_ws(':', 'source', 'vacancy_id'))
    selected = selected.withColumn('published_at', F.expr('try_cast(published_at as date)')) \
        .withColumn('snapshot_date', F.expr('try_cast(snapshot_date as date)')) \
        .withColumn('salary_from_num', F.expr('try_cast(salary_from as double)')) \
        .withColumn('salary_to_num', F.expr('try_cast(salary_to as double)')) \
        .withColumn('gross_bool', F.expr('try_cast(gross as boolean)'))
    for field in ('vacancy_id', 'employer_id', 'employer_inn', 'employer_ogrn'):
        # Идентификаторы оставляем строками: это ключи, а не измерения.
        selected = selected.withColumn(field, F.trim(F.col(field)))
    selected = selected.withColumn('skills', F.expr("array_sort(array_distinct(filter(transform(split(coalesce(key_skills, ''), ';'), x -> lower(trim(x))), x -> x <> '')))"))
    selected = selected.withColumn('publication_month', F.date_format('published_at', 'yyyy-MM'))
    lo, hi = F.col('salary_from_num'), F.col('salary_to_num')
    valid_bounds = ((lo.isNull() | ((lo > 0) & ~F.isnan(lo))) & (hi.isNull() | ((hi > 0) & ~F.isnan(hi))) &
                    (lo.isNull() | hi.isNull() | (lo <= hi)) & (lo.isNotNull() | hi.isNotNull()))
    # Проверка 1: не теряем вакансии без зарплаты; ошибочные вилки не участвуют в медиане.
    salary_entered = (F.trim('salary_from') != '') | (F.trim('salary_to') != '')
    parse_ok = ((F.trim('salary_from') == '') | lo.isNotNull()) & ((F.trim('salary_to') == '') | hi.isNotNull())
    midpoint = F.when(lo.isNotNull() & hi.isNotNull(), (lo+hi)/2).otherwise(F.coalesce(lo,hi))
    selected = selected.withColumn('salary_bounds_ok', F.coalesce(valid_bounds & parse_ok, F.lit(False))) \
        .withColumn('salary_amount', F.when(F.col('salary_bounds_ok'), midpoint))
    # ДЗ3: исходная методика сохраняется для независимой сверки, без нового диапазона.
    selected = selected.withColumn('salary_hw3', F.when((F.col('currency')=='RUR') & (F.col('gross')=='false') & F.col('salary_bounds_ok'), midpoint))
    keys = [(r.currency, r.published_at) for r in selected.filter(F.col('salary_amount').isNotNull() & (F.col('currency')!='RUR') & (F.col('currency')!='') & F.col('published_at').isNotNull()).select('currency','published_at').distinct().collect()]
    rates = [] if rub_only else load_rates(keys, ROOT / 'cbr_rates.csv')
    rate_df = spark.createDataFrame(rates, 'currency string, published_at date, fx_rate double')
    selected = selected.join(F.broadcast(rate_df), ['currency','published_at'], 'left') \
        .withColumn('fx_rate', F.when(F.col('currency')=='RUR', F.lit(1.0)).otherwise(F.col('fx_rate')))
    # Оценка НДФЛ за 2023–2024: годовой доход = 12 одинаковых месячных окладов,
    # 13% до 5 млн руб. и 15% выше. Вычеты и другие доходы неизвестны.
    rub = F.col('salary_amount') * F.col('fx_rate')
    annual = rub * 12
    tax = F.least(annual, F.lit(5_000_000.0))*0.13 + F.greatest(annual-5_000_000.0, F.lit(0.0))*0.15
    selected = selected.withColumn('salary_rub_before_tax', rub) \
        .withColumn('salary_net_unchecked', F.when(F.col('gross_bool') == True, rub-tax/12).when(F.col('gross_bool') == False, rub))
    # Проверка 2: отсекаем неправдоподобные суммы (только из зарплатной статистики).
    selected = selected.withColumn('salary_net_rub', F.when(F.col('salary_net_unchecked').between(10000, 2000000), F.col('salary_net_unchecked')))
    # Проверка 3: ключ и название нужны для идентификации записи.
    required = F.lit(True)
    for name in ('source','vacancy_id','name','area'):
        required = required & F.col(name).isNotNull() & (F.trim(name)!='')
    # Проверка 4: отсутствие/ошибка даты и будущая дата ломают месячные партиции.
    date_ok = F.col('published_at').isNotNull() & (F.col('published_at')<=F.current_date())
    # Проверка 5: навыки без дублей, пустых элементов, в нормализованном виде.
    skills_ok = F.expr("skills is not null and size(skills) = size(array_distinct(skills)) and forall(skills, x -> x <> '' and x = lower(trim(x)))")
    # Проверка 6: если зарплата задана, должны быть известны валюта и тип gross.
    metadata_ok = F.col('gross_bool').isNotNull() & F.col('fx_rate').isNotNull()
    checks = {
        'missing_required': ~required, 'invalid_publication_date': ~date_ok, 'invalid_skills': ~skills_ok,
        'invalid_salary_bounds': salary_entered & ~F.col('salary_bounds_ok'),
        'salary_outside_range': F.col('salary_net_unchecked').isNotNull() & F.col('salary_net_rub').isNull(),
        'salary_missing_currency_or_gross': F.col('salary_amount').isNotNull() & ~metadata_ok,
    }
    selected = selected.cache()
    stats = selected.agg(F.count('*').alias('selected'), *[F.sum(F.when(expr,1).otherwise(0)).alias(name) for name,expr in checks.items()],
                         F.count('salary_hw3').alias('salary_hw3_n'), F.count('salary_net_rub').alias('salary_net_n'),
                         F.sum(F.when(F.size('skills')>0,1).otherwise(0)).alias('with_skills')).first().asDict()
    stats['duplicate_ids'] = selected.groupBy('vid').count().filter('count > 1').count()
    dump(out/'quality.json', stats)
    if any(stats[k] for k in ('missing_required','invalid_publication_date','invalid_skills','duplicate_ids')):
        raise ValueError('Критическая ошибка качества; см. quality.json')
    return selected.drop('salary_from','salary_to','gross','key_skills') \
        .withColumnRenamed('salary_from_num','salary_from').withColumnRenamed('salary_to_num','salary_to').withColumnRenamed('gross_bool','gross'), stats


def to_arrow(df, target):
    df.write.mode('overwrite').parquet(str(target))
    return pq.read_table(target)


def gold_aggregates(silver):
    # posexplode с индексами исключает перестановки и повторное использование навыка.
    base = silver.select('vid','skills','salary_hw3','salary_net_rub')
    one = base.select('*', F.posexplode('skills').alias('i','a'))
    two = one.select('*', F.posexplode('skills').alias('j','b')).filter('i < j')
    three = two.select('*', F.posexplode('skills').alias('l','c')).filter('j < l')
    def stack(df, fields):
        return df.select('vid','salary_hw3','salary_net_rub', F.lit(len(fields)).alias('k'), F.array(*fields).alias('skills'))
    stacks = stack(one,['a']).unionByName(stack(two,['a','b'])).unionByName(stack(three,['a','b','c']))
    return stacks.groupBy('k','skills').agg(F.count('*').alias('vacancy_count'), F.count('salary_net_rub').alias('salary_n'),
        F.median('salary_net_rub').alias('median_raw'), F.count('salary_hw3').alias('salary_hw3_n'), F.median('salary_hw3').alias('median_hw3_raw'))


def version(agg, threshold):
    return agg.select('k','skills','vacancy_count','salary_n', F.when(F.col('salary_n')>=threshold,F.col('median_raw')).alias('median_net_rub'),
                      'salary_hw3_n', F.when(F.col('salary_hw3_n')>=threshold,F.col('median_hw3_raw')).alias('median_hw3_rub'), F.lit(threshold).alias('threshold'))


def verify_gold(table, out):
    expected, salaries, _ = load_reference(ROOT/'hw3_reference')
    old_snapshot = table.metadata.refs['hw3'].snapshot_id
    old_rows = table.scan(snapshot_id=old_snapshot).to_arrow().to_pylist()
    new_rows = table.scan().to_arrow().to_pylist()
    old = {tuple(r['skills']): r for r in old_rows}; new = {tuple(r['skills']): r for r in new_rows}
    result = []
    for k in (1,2,3):
        keys = {s for s in old.keys() | expected.keys() if len(s)==k}
        top = sorted(keys, key=lambda s:(-expected.get(s,0),s))[:10]
        ref_errors = []
        for s in keys:
            r = old.get(s, {})
            if r.get('vacancy_count') != expected.get(s) or r.get('salary_hw3_n') != len(salaries.get(s,[])) or r.get('median_hw3_rub') != median(salaries.get(s,[]),30):
                ref_errors.append(list(s))
        changes = [s for s in keys if s in old and s in new and old[s]['median_net_rub'] is None and new[s]['median_net_rub'] is not None]
        invariant_errors = 0
        for s in keys:
            a,b = old.get(s),new.get(s)
            if a is None or b is None or any(a[c]!=b[c] for c in ('vacancy_count','salary_n','salary_hw3_n')) or (a['median_net_rub'] is not None and a['median_net_rub']!=b['median_net_rub']) or (b['median_net_rub'] is not None)!=(b['salary_n']>=10) or (a['median_net_rub'] is not None)!=(a['salary_n']>=30):
                invariant_errors += 1
        top_rows = [dict(skills=list(s), hw3_count=expected.get(s), spark_count=old.get(s,{}).get('vacancy_count'),
                         hw3_salary_n=len(salaries.get(s,[])), hw3_median30=median(salaries.get(s,[]),30),
                         spark_hw3_median30=old.get(s,{}).get('median_hw3_rub'), net_salary_n=old.get(s,{}).get('salary_n'),
                         net_median30=old.get(s,{}).get('median_net_rub'), net_median10=new.get(s,{}).get('median_net_rub')) for s in top]
        csv_out(out/f'top10_{k}.csv', top_rows)
        csv_out(out/f'new_medians_{k}.csv', [new[s] for s in sorted(changes)])
        result.append(dict(k=k, unique=len(keys), hw3_errors=len(ref_errors), error_examples=ref_errors[:10],
                           invariant_errors=invariant_errors, median30=sum(old[s]['median_net_rub'] is not None for s in keys if s in old),
                           median10=sum(new[s]['median_net_rub'] is not None for s in keys if s in new), newly_visible=len(changes)))
    history = [dict(snapshot_id=s.snapshot_id, parent_id=s.parent_snapshot_id,
                    timestamp=datetime.fromtimestamp(s.timestamp_ms/1000,timezone.utc).isoformat(), operation=str(s.summary.operation) if s.summary else None) for s in table.snapshots()]
    dump(out/'snapshots.json', dict(tag='hw3', old_snapshot_id=old_snapshot, current_snapshot_id=table.current_snapshot().snapshot_id, history=history))
    dump(out/'comparison.json', result)
    print(json.dumps(history, ensure_ascii=False, indent=2))
    assert old.keys()==new.keys() and old_snapshot!=table.current_snapshot().snapshot_id
    assert all(r['hw3_errors']==r['invariant_errors']==0 for r in result), 'Сверка не пройдена: см. comparison.json'
    return result


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--csv', required=True)
    parser.add_argument('--driver-memory', default='2g')
    parser.add_argument('--threads', type=int, default=2)
    parser.add_argument('--rub-only', action='store_true', help='Диагностика без ЦБ: исключает иностранные валюты, не полный вариант')
    parser.add_argument('--skip-ml', action='store_true')
    parser.add_argument('--no-archive', action='store_true')
    args = parser.parse_args()
    source = Path(args.csv).resolve(); assert source.is_file(), source
    work = ROOT/'runs'/datetime.now().strftime('%Y%m%d-%H%M%S-%f'); work.mkdir(parents=True)
    out = work/'results'; out.mkdir(); stage = work/'stage'; stage.mkdir()
    lake = work/'lake'; lake.mkdir(); warehouse = lake/'warehouse'; warehouse.mkdir()
    os.environ.setdefault('SPARK_LOCAL_IP','127.0.0.1')
    os.environ.setdefault('PYSPARK_SUBMIT_ARGS', f'--driver-memory {args.driver_memory} pyspark-shell')
    catalog = load_catalog('local', type='sql', uri=f'sqlite:///{(lake/"catalog.db").as_posix()}', warehouse=warehouse.as_uri())
    for ns in ('bronze','silver','gold'): catalog.create_namespace(ns)
    status = dict(complete=False, source=str(source), run_directory=str(work), rub_only=args.rub_only, skip_ml=args.skip_ml)
    dump(out/'status.json',status)
    spark = None
    try:
        print('Bronze: CSV -> Iceberg')
        bronze, total = bronze_load(catalog, source)
        export_scan(bronze, stage/'bronze')
        spark = SparkSession.builder.master(f'local[{args.threads}]').appName('HW5 Mobile Iceberg').config('spark.sql.shuffle.partitions','12').config('spark.sql.session.timeZone','UTC').config('spark.ui.enabled','false').getOrCreate()
        spark.sparkContext.setLogLevel('WARN')
        raw = spark.read.parquet(str(stage/'bronze'))
        actual = raw.count(); assert actual==total
        dump(out/'bronze.json',dict(rows=total, all_strings=all(t=='string' for _,t in raw.dtypes), columns=raw.columns, snapshot_id=bronze.current_snapshot().snapshot_id))
        assert all(t=='string' for _,t in raw.dtypes)
        print('Silver: PySpark -> Iceberg')
        clean, quality = silver_frame(raw,spark,out,args.rub_only)
        clean_arrow = to_arrow(clean,stage/'silver_write')
        silver = catalog.create_table('silver.vacancies',schema=clean_arrow.schema)
        with silver.update_spec() as spec:
            spec.add_field('publication_month', IdentityTransform(), 'publication_month')
        silver.append(clean_arrow)
        clean.unpersist()
        dump(out/'silver_partitions.json',silver.inspect.partitions().to_pylist())
        export_scan(silver,stage/'silver_read')
        clean_read = spark.read.parquet(str(stage/'silver_read'))
        assert clean_read.count()==quality['selected']
        print('Gold: точные медианы, пороги 30 и 10')
        agg = gold_aggregates(clean_read).cache()
        old_arrow = to_arrow(version(agg,30),stage/'gold30')
        gold = catalog.create_table('gold.skill_stacks',schema=old_arrow.schema)
        gold.append(old_arrow)
        gold.manage_snapshots().create_tag(gold.current_snapshot().snapshot_id,'hw3').commit()
        gold = catalog.load_table('gold.skill_stacks')
        new_arrow = to_arrow(version(agg,10),stage/'gold10')
        gold.overwrite(new_arrow)
        gold = catalog.load_table('gold.skill_stacks')
        comparison = verify_gold(gold,out)
        agg.unpersist()
        if not args.skip_ml:
            print('Spark ML: обучение и проверка по месяцам')
            from ml_bonus import train_model
            train_model(raw,out)
        from report import make_report
        make_report(out,quality,comparison,total,args)
        spark.stop(); spark=None
        shutil.rmtree(stage)
        if not args.no_archive:
            # SQLite и metadata содержат абсолютные пути: внутри Docker /project стабилен.
            archive = shutil.make_archive(str(work/'iceberg_tables'),'zip',root_dir=work,base_dir='lake')
            status['archive']=archive
        status.update(complete=True, full_variant=not(args.rub_only or args.skip_ml), rows=total, selected=quality['selected'])
        dump(out/'status.json',status)
        print('Готово:',work)
    except Exception as exc:
        status['error']=repr(exc); dump(out/'status.json',status); raise
    finally:
        if spark is not None: spark.stop()


if __name__=='__main__':
    main()
