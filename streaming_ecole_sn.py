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
    window, avg, sum as spark_sum, count, when, coalesce, current_timestamp, year
)
from pyspark.sql.types import StructType, StructField, StringType, FloatType, IntegerType, BooleanType

# Mot secret pour l'anonymisation (vient de la variable ECOLE_SECRET_SALT)
SALT = os.environ.get('ECOLE_SECRET_SALT', 'default_salt')
spark = SparkSession.builder.appName('Ecole_SN_Streaming') \
    .config('spark.sql.shuffle.partitions', '4').getOrCreate()
spark.sparkContext.setLogLevel('WARN')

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
        count('eleve_id_secure').alias('nb_eleves')
    )
    .withColumn('risque_decrochage',
        when(coalesce(col('note_moy'), lit(10)) < 7.0, lit('ELEVE'))
        .when(coalesce(col('note_moy'), lit(10)) < 10.0, lit('MOYEN'))
        .otherwise(lit('FAIBLE')))
)

q1 = (risque_df.select(to_json(struct('*')).alias('value'))
    .writeStream.format('kafka')
    .option('kafka.bootstrap.servers', 'kafka:9092')
    .option('topic', 'ecole_alerts')
    .option('checkpointLocation', '/tmp/ecole_risque_ckpt')
    .outputMode('update').start())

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