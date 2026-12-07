"""Дополнительная часть: классификация по тексту описания вакансии."""
from pyspark.ml import Pipeline
from pyspark.ml.classification import LogisticRegression
from pyspark.ml.evaluation import BinaryClassificationEvaluator
from pyspark.ml.feature import RegexTokenizer, HashingTF
from pyspark.sql import functions as F
from pyspark.storagelevel import StorageLevel

from reference import PATTERN, ROLE


def train_model(raw, out):
    from run import dump
    # Метка из фильтра варианта, но название/роль не подаются в модель как признаки.
    label = ((F.col('role')==ROLE) & F.lower(F.col('name')).rlike(PATTERN))
    data = raw.select(F.concat_ws(':','source','vacancy_id').alias('vid'),
                      F.date_format(F.expr('try_cast(published_at as date)'), 'yyyy-MM').alias('month'),
                      F.coalesce(F.col('description'),F.lit('')).alias('description'),
                      F.when(label,1.0).otherwise(0.0).alias('label'))
    if data.filter(F.col('month').isNull()).count():
        raise ValueError('Некорректная дата в исходном слое для ML')
    months = [r.month for r in data.select('month').distinct().orderBy('month').collect()]
    if len(months)<3:
        raise ValueError('Недостаточно месяцев для временного разделения')
    train_months,test_months = months[:-2],months[-2:]
    train = data.filter(F.col('month').isin(train_months))
    test = data.filter(F.col('month').isin(test_months))
    overlap = train.select('vid').distinct().join(test.select('vid').distinct(),'vid','inner').count()
    if overlap:
        raise ValueError(f'Вакансии одновременно в train/test: {overlap}')
    tokenizer = RegexTokenizer(inputCol='description',outputCol='tokens',pattern=r'[^\p{L}\p{N}]+',minTokenLength=2,toLowercase=True)
    hashing = HashingTF(inputCol='tokens',outputCol='features',numFeatures=16384,binary=True)
    # Tokenizer и HashingTF не обучаются на тестовых данных.
    prep = Pipeline(stages=[tokenizer,hashing]).fit(train)
    def features(df):
        return prep.transform(df).select('vid','month','label','features').persist(StorageLevel.DISK_ONLY)
    train_f = features(train)
    test_f = features(test)
    counts = {int(r.label):r['count'] for r in train_f.groupBy('label').count().collect()}
    if set(counts)!={0,1}:
        raise ValueError('В обучении должны быть оба класса')
    weights = {k:sum(counts.values())/(2*v) for k,v in counts.items()}
    weighted = train_f.withColumn('weight', F.when(F.col('label')==1,weights[1]).otherwise(weights[0]))
    model = LogisticRegression(featuresCol='features',labelCol='label',weightCol='weight',maxIter=15,regParam=0.1,standardization=True).fit(weighted)
    pred = model.transform(test_f).persist(StorageLevel.DISK_ONLY)
    confusion = {(int(r.label),int(r.prediction)):r['count'] for r in pred.groupBy('label','prediction').count().collect()}
    tn,fp,fn,tp = [confusion.get(pair,0) for pair in [(0,0),(0,1),(1,0),(1,1)]]
    precision = tp/(tp+fp) if tp+fp else 0.0
    recall = tp/(tp+fn) if tp+fn else 0.0
    f1 = 2*precision*recall/(precision+recall) if precision+recall else 0.0
    result = dict(train_months=train_months,test_months=test_months,train_rows=sum(counts.values()),train_positive=counts[1],
                  test_rows=tn+fp+fn+tp,test_positive=fn+tp,overlapping_ids=overlap,tn=tn,fp=fp,fn=fn,tp=tp,
                  precision=precision,recall=recall,f1=f1,accuracy=(tp+tn)/(tp+tn+fp+fn),
                  majority_accuracy=(tn+fp)/(tp+tn+fp+fn),
                  area_under_roc=BinaryClassificationEvaluator(metricName='areaUnderROC').evaluate(pred),
                  area_under_pr=BinaryClassificationEvaluator(metricName='areaUnderPR').evaluate(pred),
                  classifier='LogisticRegression with class weights',features='description only; RegexTokenizer + binary HashingTF (16384)')
    dump(out/'ml_metrics.json',result)
    prep.write().overwrite().save(str(out/'ml_preprocessing'))
    model.write().overwrite().save(str(out/'ml_model'))
    pred.select('vid','month','label','prediction').write.mode('overwrite').parquet(str(out/'ml_predictions'))
    pred.unpersist();train_f.unpersist();test_f.unpersist()
