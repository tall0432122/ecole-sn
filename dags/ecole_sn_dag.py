# dags/ecole_sn_dag.py — DAG Airflow Ecole-SN
from airflow import DAG
from airflow.operators.python import PythonOperator, BranchPythonOperator
from airflow.operators.dummy import DummyOperator
from airflow.utils.dates import days_ago
from datetime import timedelta
import subprocess, logging

logger = logging.getLogger('ecole_dag')
default_args = {'owner': 'seye_ahmed', 'retries': 2, 'retry_delay': timedelta(minutes=5)}

def check_decrochage(**ctx):
    """Compte les classes en urgence dans Hive et choisit la suite."""
    from pyhive import hive
    conn = hive.Connection(host='hive-metastore', port=10000)
    cur = conn.cursor()
    cur.execute('SELECT COUNT(*) FROM ecole_sn.vue_classes_urgence')
    n = cur.fetchone()[0]
    logger.info(f'Classes en urgence : {n}')
    return 'retrain_model' if n > 5 else 'generate_alerts'

def retrain_model(**ctx):
    """Demande au service 'trainer' (qui a Spark) de réentraîner le modèle."""
    import urllib.request
    req = urllib.request.Request('http://trainer:8000/', data=b'', method='POST')
    with urllib.request.urlopen(req, timeout=3600) as rep:
        logger.info(rep.read().decode('utf-8'))

def generate_alerts(**ctx):
    """Écrit les alertes des directeurs (avec recommandation) dans HBase."""
    import happybase
    from pyhive import hive
    from datetime import datetime
    from recommandations import recommander
    conn_hbase = happybase.Connection('hbase', port=9090); conn_hbase.open()
    conn_hive = hive.Connection(host='hive-metastore', port=10000)
    cur = conn_hive.cursor()
    cur.execute('SELECT academie,type_etab,niveau,note_moy FROM ecole_sn.vue_classes_urgence LIMIT 50')
    table = conn_hbase.table(b'ecole:alertes_directeur')
    for row in cur.fetchall():
        acad, etab, niv, note = row
        key = f'{acad}_{etab}_{niv}'.encode()
        table.put(key, {b'alerte:academie': acad.encode(),
                        b'alerte:type_etab': etab.encode(),
                        b'alerte:niveau': niv.encode(),
                        b'alerte:note_moy': str(round(note, 2)).encode(),
                        b'alerte:recommandation': recommander(etab, niv, note).encode('utf-8'),
                        b'alerte:ts': datetime.utcnow().isoformat().encode()})
    conn_hbase.close()

with DAG('ecole_sn_monitoring', default_args=default_args,
         schedule_interval='0 5 1 * *', start_date=days_ago(1), catchup=False,
         tags=['ecole-sn', 'education', 'decrochage']) as dag:
    start = DummyOperator(task_id='start')
    end = DummyOperator(task_id='end', trigger_rule='none_failed_min_one_success')
    branch = BranchPythonOperator(task_id='check_decrochage',
                                  python_callable=check_decrochage)
    t_train = PythonOperator(task_id='retrain_model',
                             python_callable=retrain_model)
    t_alert = PythonOperator(task_id='generate_alerts',
                             python_callable=generate_alerts,
                             trigger_rule='none_failed_min_one_success')
    start >> branch >> [t_train, t_alert]
    t_train >> t_alert >> end; t_alert >> end