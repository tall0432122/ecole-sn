# train_decrochage_model.py — Entraînement du modèle de risque de décrochage Ecole-SN
# Compare Random Forest et Gradient Boosting (F1-score), puis une régression de la note (RMSE, R²)
import json
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, when
from pyspark.ml import Pipeline
from pyspark.ml.feature import StringIndexer, VectorAssembler
from pyspark.ml.classification import RandomForestClassifier, GBTClassifier
from pyspark.ml.regression import RandomForestRegressor
from pyspark.ml.evaluation import MulticlassClassificationEvaluator, RegressionEvaluator

DATA_PATH = '/opt/data/notes_anonymisees'   # notes anonymisées écrites par Spark Streaming
MODEL_DIR = '/opt/models'

spark = SparkSession.builder.appName('Ecole_SN_Training').getOrCreate()
spark.sparkContext.setLogLevel('WARN')

# 1. Lecture des données (aucun nom, aucun prénom : seulement eleve_id_secure)
df = (spark.read.orc(DATA_PATH)
      .dropna(subset=['note', 'type_etab', 'academie', 'niveau', 'matiere', 'trimestre']))
# Cible : élève à risque si note < 7 (même seuil que les vues Hive)
df = df.withColumn('label', when(col('note') < 7.0, 1.0).otherwise(0.0))
print(f'RESULTAT Nombre de notes : {df.count()}')

# 2. Variables d'entrée : on transforme le texte en nombres
cat_cols = ['type_etab', 'academie', 'niveau', 'matiere']
indexers = [StringIndexer(inputCol=c, outputCol=c + '_idx', handleInvalid='keep') for c in cat_cols]
assembler = VectorAssembler(inputCols=[c + '_idx' for c in cat_cols] + ['trimestre'],
                            outputCol='features')

# 3. 80 % pour apprendre, 20 % pour tester
train, test = df.randomSplit([0.8, 0.2], seed=42)

# 4. Comparaison Random Forest / Gradient Boosting (F1-score)
f1_eval = MulticlassClassificationEvaluator(labelCol='label', predictionCol='prediction',
                                            metricName='f1')
algos = {
    'RandomForest': RandomForestClassifier(labelCol='label', featuresCol='features',
                                           numTrees=50, seed=42),
    'GradientBoosting': GBTClassifier(labelCol='label', featuresCol='features',
                                      maxIter=30, seed=42),
}
resultats, meilleur_nom, meilleur_f1, meilleur_modele = {}, None, -1.0, None
for nom, algo in algos.items():
    modele = Pipeline(stages=indexers + [assembler, algo]).fit(train)
    f1 = f1_eval.evaluate(modele.transform(test))
    resultats[nom] = round(f1, 4)
    print(f'RESULTAT {nom} : F1 = {f1:.4f}')
    if f1 > meilleur_f1:
        meilleur_nom, meilleur_f1, meilleur_modele = nom, f1, modele

# 5. Régression de la note (RMSE et R²)
reg = Pipeline(stages=indexers + [assembler,
        RandomForestRegressor(labelCol='note', featuresCol='features',
                              numTrees=50, seed=42)]).fit(train)
pred = reg.transform(test)
rmse = RegressionEvaluator(labelCol='note', predictionCol='prediction', metricName='rmse').evaluate(pred)
r2 = RegressionEvaluator(labelCol='note', predictionCol='prediction', metricName='r2').evaluate(pred)
print(f'RESULTAT Régression de la note : RMSE = {rmse:.4f} | R2 = {r2:.4f}')

# 6. Sauvegarde du meilleur modèle et des résultats
meilleur_modele.write().overwrite().save(f'{MODEL_DIR}/modele_decrochage')
reg.write().overwrite().save(f'{MODEL_DIR}/modele_note')
metrics = {'meilleur_modele': meilleur_nom, 'f1_score': resultats,
           'regression_note': {'rmse': round(rmse, 4), 'r2': round(r2, 4)}}
with open(f'{MODEL_DIR}/metrics.json', 'w', encoding='utf-8') as f:
    json.dump(metrics, f, indent=2, ensure_ascii=False)
print(f'RESULTAT Meilleur modèle : {meilleur_nom} (sauvegardé dans {MODEL_DIR})')
spark.stop()