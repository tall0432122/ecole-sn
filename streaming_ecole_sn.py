# streaming_ecole_sn.py — Pipeline Spark Streaming Ecole-SN
# Score de risque décrochage + détection classes à risque
import os
import sys
sys.path.insert(0, '/opt/app')            # pour trouver schemas.py
import pandera.errors as pa_errors
from schemas import schema_notes_anonymisees
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, sha2, concat, lit, from_json, to_json, struct,
    window, avg, sum as spark_sum, count, when, coalesce, current_timestamp, year,
    least, greatest, round as spark_round
)
from pyspark.sql.types import StructType, StructField, StringType, FloatType, IntegerType, BooleanType

# Mot secret pour l'anonymisation (vient de la variable ECOLE_SECRET_SALT)
SALT = os.environ.get('ECOLE_SECRET_SALT', 'default_salt')
spark = SparkSession.builder.appName('Ecole_SN_Streaming') \
    .config('spark.sql.shuffle.partitions', '4').getOrCreate()
spark.sparkContext.setLogLevel('WARN')
# Réglages du score de risque composite (modifiables)
SEUIL_ELEVE = 0.35     # score >= 0.35 -> risque ELEVE
SEUIL_MOYEN = 0.30     # score >= 0.30 -> risque MOYEN, sinon FAIBLE

# Forme des messages de notes envoyés par le simulateur
note_schema = StructType([
    StructField('eleve_id',  StringType(), True),
    StructField('nom',       StringType(), True),
    StructField('prenom',    StringType(), True),
    StructField('academie',  StringType(), True),
    StructField('type_etab', StringType(), True),
    StructField('niveau',    StringType(), True),
    StructField('matiere',   StringType(), True),
    StructField('note',      FloatType(),  True),
    StructField('trimestre', IntegerType(), True),
    StructField('timestamp', StringType(), True),
])

notes_df = (spark.readStream.format('kafka')
    .option('kafka.bootstrap.servers', 'kafka:9092')
    .option('subscribe', 'ecole_notes_raw').load()
    .select(from_json(col('value').cast('string'), note_schema).alias('d')).select('d.*')
    .withColumn('event_ts', current_timestamp())
    # Privacy renforcée — MINEURS : drop nom, prénom, conservation eleve_id_secure uniquement
    .withColumn('eleve_id_secure', sha2(concat(col('eleve_id'), lit(SALT)), 256))
    .drop('eleve_id', 'nom', 'prenom', 'matricule')
)

# Score moyen par académie et niveau (fenêtre 4 semaines)
risque_df = (notes_df
    .withWatermark('event_ts', '7 days')
    .groupBy(window('event_ts', '28 days', '7 days'), 'academie', 'type_etab', 'niveau')
    .agg(
        avg('note').alias('note_moy'),
        count('eleve_id_secure').alias('nb_eleves'),
        # Progression : moyenne du trimestre 3 moins moyenne du trimestre 1
        (avg(when(col('trimestre') == 3, col('note')))
         - avg(when(col('trimestre') == 1, col('note')))).alias('progression')
    )
    .withColumn('risque_decrochage',
        when(coalesce(col('note_moy'), lit(10)) < 7.0, lit('ELEVE'))
        .when(coalesce(col('note_moy'), lit(10)) < 10.0, lit('MOYEN'))
        .otherwise(lit('FAIBLE')))
)

# --- Absences : moyenne par académie sur 28 jours (aucun identifiant d'élève gardé) ---
absence_schema = StructType([
    StructField('eleve_id',        StringType(),  True),
    StructField('academie',        StringType(),  True),
    StructField('nb_absences_sem', IntegerType(), True),
    StructField('justifiees',      BooleanType(), True),
    StructField('semaine',         IntegerType(), True),
    StructField('timestamp',       StringType(),  True),
])

absences_df = (spark.readStream.format('kafka')
    .option('kafka.bootstrap.servers', 'kafka:9092')
    .option('subscribe', 'ecole_absences_raw').load()
    .select(from_json(col('value').cast('string'), absence_schema).alias('d')).select('d.*')
    .withColumn('event_ts', current_timestamp())
    .drop('eleve_id')
)

absences_agg = (absences_df
    .withWatermark('event_ts', '7 days')
    .groupBy(window('event_ts', '28 days', '7 days'), 'academie')
    .agg(avg('nb_absences_sem').alias('abs_moy'))
)

def ecrire_absences(batch_df, batch_id):
    """Garde la table des absences moyennes (petite table, réécrite à chaque lot)."""
    batch_df.write.mode('overwrite').orc('/opt/data/absences_academie')

# --- Score composite : notes + absences + progression ---
def calculer_score_et_envoyer(batch_df, batch_id):
    """Calcule le score de risque composite et l'envoie dans le topic ecole_alerts."""
    try:
        try:
            absences = spark.read.orc('/opt/data/absences_academie')
            df = batch_df.join(absences, on=['academie', 'window'], how='left')
        except Exception:                      # pas encore de données d'absences
            df = batch_df.withColumn('abs_moy', lit(None).cast('double'))
        df = (df
            .withColumn('abs_moy', coalesce(col('abs_moy'), lit(0.0)))
            .withColumn('progression', coalesce(col('progression'), lit(0.0)))
            .withColumn('score_notes', (lit(20.0) - coalesce(col('note_moy'), lit(10.0))) / 20.0)
            .withColumn('score_absences', least(col('abs_moy') / 10.0, lit(1.0)))
            .withColumn('score_progression',
                        least(greatest(-col('progression'), lit(0.0)) / 5.0, lit(1.0)))
            .withColumn('score_risque', spark_round(
                0.5 * col('score_notes') + 0.3 * col('score_absences')
                + 0.2 * col('score_progression'), 3))
            .withColumn('risque_decrochage',
                when(col('score_risque') >= SEUIL_ELEVE, lit('ELEVE'))
                .when(col('score_risque') >= SEUIL_MOYEN, lit('MOYEN'))
                .otherwise(lit('FAIBLE')))
            .cache())
        n = df.count()
        (df.select(to_json(struct('*')).alias('value'))
           .write.format('kafka')
           .option('kafka.bootstrap.servers', 'kafka:9092')
           .option('topic', 'ecole_alerts').save())
        df.unpersist()
        print(f'SCORE lot {batch_id} : {n} groupes scores')
    except Exception as e:
        print(f'SCORE lot {batch_id} : ERREUR {str(e)[:300]}')

q1 = (risque_df.writeStream
    .foreachBatch(calculer_score_et_envoyer)
    .option('checkpointLocation', '/tmp/ecole_score_ckpt')
    .outputMode('update')
    .trigger(processingTime='1 minute')
    .start())

q3 = (absences_agg.writeStream
    .foreachBatch(ecrire_absences)
    .option('checkpointLocation', '/tmp/ecole_absences_ckpt')
    .outputMode('complete')
    .trigger(processingTime='1 minute')
    .start())

# Notes anonymisées vers le dossier lu par Hive (aucun nom, aucun prénom, aucun id en clair)
notes_hive = (notes_df
    .withColumn('annee', year('event_ts'))
    .withColumn('ingestion_ts', col('event_ts'))
    .withColumn('note', col('note').cast('double'))
    .withColumn('academie_part', col('academie'))
    .select('eleve_id_secure', 'academie', 'type_etab', 'niveau', 'matiere',
            'note', 'trimestre', 'annee', 'ingestion_ts', 'academie_part')
)



def valider_et_ecrire(batch_df, batch_id):
    """Valide un lot avec Pandera.
    Lignes valides -> dossier lu par Hive. Lignes invalides -> quarantaine.
    Un lot à la structure invalide (colonne en trop...) est refusé et jamais sauvegardé."""
    pdf = batch_df.toPandas()
    if pdf.empty:
        return
    invalides = pdf.iloc[0:0]
    try:
        valides = schema_notes_anonymisees.validate(pdf, lazy=True)
    except pa_errors.SchemaErrors as err:
        idx = err.failure_cases['index'].dropna().unique()
        if len(idx) == 0:
            print(f'VALIDATION lot {batch_id} : REFUSE (structure invalide, rien sauvegarde)')
            return
        invalides = pdf.loc[idx]
        valides = pdf.drop(index=idx)
    if len(valides) > 0:
        (spark.createDataFrame(valides, schema=batch_df.schema)
            .write.mode('append').partitionBy('academie_part').orc('/opt/data/notes_anonymisees'))
    if len(invalides) > 0:
        os.makedirs('/opt/data/quarantaine', exist_ok=True)
        invalides.to_csv(f'/opt/data/quarantaine/lot_{batch_id}.csv', index=False)
    print(f'VALIDATION lot {batch_id} : {len(valides)} valides, {len(invalides)} en quarantaine')

q2 = (notes_hive.writeStream
    .foreachBatch(valider_et_ecrire)
    .option('checkpointLocation', '/tmp/ecole_notes_valides_ckpt')
    .trigger(processingTime='2 minutes')
    .start())

spark.streams.awaitAnyTermination()