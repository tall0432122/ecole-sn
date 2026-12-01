\# Ecole-SN — Prédiction du décrochage scolaire au Sénégal



Projet tutoré — Master 2 Big Data \& Intelligence Artificielle, Université Alioune Diop de Bambey (2025-2026)

Enseignant : Mr Ahmed Ben Sidy Bouya SEYE

Auteurs : Mamadou Malik Tall et Matar Lo



## Objectif

Repérer tôt les élèves à risque de décrochage scolaire, pour aider les inspections académiques à choisir où intervenir. Le système :

- ingère 3 sources : DPRE (notes), SIMEN (absences) et ANSD (données socio-économiques) ;
- protège les mineurs : nom et prénom supprimés, identifiant haché (SHA-256), validation stricte avec Pandera ;
- calcule un score de risque par classe (notes + absences + progression) ;
- entraîne un modèle (Random Forest et Gradient Boosting) ;
- écrit des alertes pour les directeurs, avec une recommandation de soutien scolaire ;
- affiche un tableau de bord.

## Architecture

```
Sources simulées (NiFi : DPRE, SIMEN, ANSD + simulateur Python)
        |
        v
     Kafka (ecole_notes_raw, ecole_absences_raw, ecole_socio_eco_raw)
        |
        v
Spark Streaming : anonymisation SHA-256, validation Pandera, score de risque
        |                                  |
        v                                  v
data/notes_anonymisees (ORC)         topic ecole_alerts
        |
        v
Hive (tables et vues) --> Airflow (DAG mensuel) --> HBase (alertes directeurs + recommandations)
                              |
                              +--> réentraînement du modèle (Random Forest / Gradient Boosting)

Les fichiers ORC de `data/notes_anonymisees` sont l'équivalent du stockage HDFS du document de départ.

Dashboard Matplotlib (dashboard.py)
```

## Prérequis

- Docker Desktop (16 Go de RAM recommandés) et Git
- Sous Windows : utiliser **Git Bash**

## Démarrage

### 1. Récupérer le projet

```bash
git clone https://github.com/tall0432122/ecole-sn.git
cd ecole-sn
cp .env.example .env        # puis remplace le mot secret dans .env
mkdir -p data/notes_anonymisees
```

### 2. Lancer l'infrastructure (`docker compose up`)

```bash
docker compose up -d zookeeper
sleep 10
docker compose up -d kafka nifi hbase hive-metastore
sleep 60
docker compose up -d spark-master spark-worker trainer airflow app
sleep 120
docker compose ps
```

Tous les services doivent être `Up`. Au premier démarrage, Docker télécharge les images (plusieurs minutes).

| Interface | Adresse |
|---|---|
| NiFi | http://localhost:8081/nifi |
| Spark | http://localhost:8080 |
| HBase | http://localhost:16010 |
| Airflow | http://localhost:8082 |

### 3. Initialiser (une seule fois)

```bash
# Topics Kafka
for t in ecole_notes_raw ecole_absences_raw ecole_socio_eco_raw ecole_alerts; do
  docker compose exec kafka kafka-topics --bootstrap-server kafka:9092 --create --if-not-exists --topic $t --partitions 1 --replication-factor 1
done

# Bibliothèques Python du conteneur app
docker compose exec app pip install -r requirements-app.txt

# Tables HBase
echo "create_namespace 'ecole'" | docker compose exec -T hbase hbase shell
docker compose exec app python hbase_setup.py

# Tables et vues Hive
MSYS_NO_PATHCONV=1 docker compose exec hive-metastore beeline -u jdbc:hive2://localhost:10000 -f /opt/app/hive_setup.sql
```

Note : `MSYS_NO_PATHCONV=1` sert seulement sous Git Bash (Windows). Ailleurs, il est inutile mais sans danger.

### 4. Lancer le pipeline

```bash
# Simulateur de notes et d'absences
docker compose exec -d app python kafka_producer_ecole_sn.py
```

Dans un deuxième terminal, le job Spark Streaming (il reste ouvert) :

```bash
MSYS_NO_PATHCONV=1 docker compose exec spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.3.2 --conf spark.jars.ivy=/tmp/.ivy /opt/app/streaming_ecole_sn.py
```

Les notes anonymisées arrivent dans `data/notes_anonymisees`, les lignes invalides dans `data/quarantaine`, et les scores de risque dans le topic `ecole_alerts`.

### 5. Airflow (surveillance et alertes)

Utilisateur : `admin`. Mot de passe :

```bash
MSYS_NO_PATHCONV=1 docker compose exec airflow cat /opt/airflow/standalone_admin_password.txt
```

Le DAG `ecole_sn_monitoring` tourne le 1er de chaque mois. Il compte les classes en urgence : s'il y en a plus de 5, il réentraîne le modèle, sinon il écrit les alertes dans HBase. Pour tester une tâche à la main :

```bash
docker compose exec airflow airflow tasks test ecole_sn_monitoring check_decrochage 2026-11-21
docker compose exec airflow airflow tasks test ecole_sn_monitoring generate_alerts 2026-11-21
echo "scan 'ecole:alertes_directeur'" | docker compose exec -T hbase hbase shell
```

### 6. NiFi (ingestion des 3 sources)

Dans NiFi, importe le template `nifi_templates/ecole_sn_ingestion.xml` (icône « Upload template » du panneau Operate), puis glisse-le sur le canvas et démarre les processeurs.

### 7. Dashboard

```bash
docker compose exec app python dashboard.py
```

L'image est enregistrée dans `docs/captures/dashboard_ecole_sn.png`.

![Dashboard](docs/captures/dashboard_ecole_sn.png)

### 8. Tests

```bash
docker compose exec app python -m pytest -v
```

## Contenu du dépôt

| Fichier | Rôle |
|---|---|
| `docker-compose.yml` | Infrastructure complète |
| `hbase_setup.py` | Création des 3 tables HBase |
| `kafka_producer_ecole_sn.py` | Simulateur de notes et d'absences |
| `streaming_ecole_sn.py` | Spark Streaming : anonymisation, validation, score de risque |
| `schemas.py` | Schéma Pandera strict (protection des mineurs) |
| `hive_setup.sql` | Tables et vues Hive |
| `dags/ecole_sn_dag.py` | DAG Airflow (branche, alertes, réentraînement) |
| `dags/recommandations.py` | Recommandations de soutien scolaire |
| `models/train_decrochage_model.py` | Entraînement (Random Forest et Gradient Boosting) |
| `models/metrics.json` | Résultats : F1-score, RMSE, R2 |
| `trainer_server.py` | Service qui lance l'entraînement pour Airflow |
| `dashboard.py` | Tableau de bord Matplotlib |
| `nifi_templates/ecole_sn_ingestion.xml` | Flux NiFi (DPRE, SIMEN, ANSD) |
| `test_schemas.py`, `test_recommandations.py` | Tests pytest |
| `requirements.txt` | Liste des bibliothèques du document de départ |
| `requirements-app.txt` | Bibliothèques installées dans le conteneur `app` |
| `.env.example` | Exemple de configuration (le vrai `.env` n'est jamais envoyé sur GitHub) |

## Protection des mineurs

1. Nom, prénom et matricule sont supprimés dès l'entrée dans Spark.
2. L'identifiant de l'élève devient un code SHA-256 avec un mot secret (`ECOLE_SECRET_SALT`).
3. Pandera en mode strict refuse toute colonne en trop et toute valeur impossible. Les lignes invalides vont en quarantaine, sans donnée personnelle.
4. HBase ne reçoit que des moyennes par académie, type d'établissement et niveau.

## Modèle

Le script compare un Random Forest et un Gradient Boosting (F1-score), puis une régression de la note (RMSE et R2). Les résultats sont dans `models/metrics.json`.

## Écarts par rapport au document de départ

- `hbase_setup.py` : syntaxe corrigée, namespace `ecole` créé, famille `alerte` pour les alertes, TTL de 30 jours.
- Images `apache/spark-py` (avec Python) au lieu de `apache/spark`.
- Table Hive `notes_anonymisees` en `EXTERNAL` : Spark écrit les fichiers ORC, Hive les lit.
- DAG : `provide_context` retiré, `trigger_rule` ajouté, planification mensuelle (barème), réentraînement via le service `trainer` (l'image Airflow n'a pas Spark).
- Spark 3.3.2 ne marche pas avec pandas 2.0 : pandas 1.5.3 est installé dans le conteneur Spark.
- Ajouts : Pandera, score de risque composite, recommandations, dashboard, flux NiFi, tests.
- Pas de service HDFS : pour limiter la mémoire utilisée, les notes anonymisées sont stockées en fichiers ORC dans le dossier `data/`, partagé entre Spark et Hive. Ce dossier joue le rôle de la « Gold layer » du schéma. Le même principe pourrait s'appliquer avec HDFS sur une machine plus puissante.

## Limites connues

- Les données sont simulées. Le F1-score est donc modeste : le seul vrai signal est le type d'établissement.
- Notes et absences n'ont pas d'identifiant commun : elles sont reliées par académie.
- Les données ANSD sont ingérées dans Kafka mais ne servent pas encore au score.
- Si le conteneur Hive est recréé (et pas seulement redémarré), sa base est effacée : relancer `hive_setup.sql`.
- Avec moins de 16 Go de RAM, démarrer seulement les services nécessaires à chaque étape.
## Captures d'écran

**02_docker_compose_ps.png**

-2(basename docs/captures/02_docker_compose_ps.png)](docs/captures/02_docker_compose_ps.png)

**02_kafka_topic_test.png**

-2(basename docs/captures/02_kafka_topic_test.png)](docs/captures/02_kafka_topic_test.png)

**03_creation_table.png**

-2(basename docs/captures/03_creation_table.png)](docs/captures/03_creation_table.png)

**03_docker_compose_ps_hbase_app.png**

-2(basename docs/captures/03_docker_compose_ps_hbase_app.png)](docs/captures/03_docker_compose_ps_hbase_app.png)

**03_tables.png**

-2(basename docs/captures/03_tables.png)](docs/captures/03_tables.png)

**04_Simulateur_Ecole-SN_démarré.png**

-2(basename docs/captures/04_Simulateur_Ecole-SN_démarré.png)](docs/captures/04_Simulateur_Ecole-SN_démarré.png)

**04_ecole_notes_raw_ecole_absences_raw.png**

-2(basename docs/captures/04_ecole_notes_raw_ecole_absences_raw.png)](docs/captures/04_ecole_notes_raw_ecole_absences_raw.png)

**04_messages_dans_Kafka.png**

-2(basename docs/captures/04_messages_dans_Kafka.png)](docs/captures/04_messages_dans_Kafka.png)

**05_Ecole_SN_Streaming_dans_Running.png**

-2(basename docs/captures/05_Ecole_SN_Streaming_dans_Running.png)](docs/captures/05_Ecole_SN_Streaming_dans_Running.png)

**05_jobe_tourne.png**

-2(basename docs/captures/05_jobe_tourne.png)](docs/captures/05_jobe_tourne.png)

**05_resultats_json_terminal.png**

-2(basename docs/captures/05_resultats_json_terminal.png)](docs/captures/05_resultats_json_terminal.png)

**05_spark_worker_alive.png**

-2(basename docs/captures/05_spark_worker_alive.png)](docs/captures/05_spark_worker_alive.png)

**06_noms_tables.png**

-2(basename docs/captures/06_noms_tables.png)](docs/captures/06_noms_tables.png)

**06_resultats_2_vues.png**

-2(basename docs/captures/06_resultats_2_vues.png)](docs/captures/06_resultats_2_vues.png)

**07_1_vue_academie_performance.png**

-2(basename docs/captures/07_1_vue_academie_performance.png)](docs/captures/07_1_vue_academie_performance.png)

**07_2_vues_classes_urgence.png**

-2(basename docs/captures/07_2_vues_classes_urgence.png)](docs/captures/07_2_vues_classes_urgence.png)

**07_apres_anonymisation.png**

-2(basename docs/captures/07_apres_anonymisation.png)](docs/captures/07_apres_anonymisation.png)

**07_données_anonymisées_stockées.png**

-2(basename docs/captures/07_données_anonymisées_stockées.png)](docs/captures/07_données_anonymisées_stockées.png)

**07_dossiers_academie_part.png**

-2(basename docs/captures/07_dossiers_academie_part.png)](docs/captures/07_dossiers_academie_part.png)

**08_Graph.png**

-2(basename docs/captures/08_Graph.png)](docs/captures/08_Graph.png)

**08_Scan_hbase.png**

-2(basename docs/captures/08_Scan_hbase.png)](docs/captures/08_Scan_hbase.png)

**08_choix_model.png**

-2(basename docs/captures/08_choix_model.png)](docs/captures/08_choix_model.png)

**08_liste_des_DAG..png**

-2(basename docs/captures/08_liste_des_DAG..png)](docs/captures/08_liste_des_DAG..png)

**09_metrics_json.png**

-2(basename docs/captures/09_metrics_json.png)](docs/captures/09_metrics_json.png)

**09_result_entrainement.png**

-2(basename docs/captures/09_result_entrainement.png)](docs/captures/09_result_entrainement.png)

**10_reentrainement_model.png**

-2(basename docs/captures/10_reentrainement_model.png)](docs/captures/10_reentrainement_model.png)

**11_tests.png**

-2(basename docs/captures/11_tests.png)](docs/captures/11_tests.png)

**12_validation_job_log.png**

-2(basename docs/captures/12_validation_job_log.png)](docs/captures/12_validation_job_log.png)

**12_validation_job_log_1.png**

-2(basename docs/captures/12_validation_job_log_1.png)](docs/captures/12_validation_job_log_1.png)

**13_message_alert.png**

-2(basename docs/captures/13_message_alert.png)](docs/captures/13_message_alert.png)

**13_score_validation.png**

-2(basename docs/captures/13_score_validation.png)](docs/captures/13_score_validation.png)

**14_scan.png**

-2(basename docs/captures/14_scan.png)](docs/captures/14_scan.png)

**14_test_passed.png**

-2(basename docs/captures/14_test_passed.png)](docs/captures/14_test_passed.png)

**16_liste_templates.png**

-2(basename docs/captures/16_liste_templates.png)](docs/captures/16_liste_templates.png)

**16_nifi_flux.png**

-2(basename docs/captures/16_nifi_flux.png)](docs/captures/16_nifi_flux.png)

**16_sortie_source_topics.png**

-2(basename docs/captures/16_sortie_source_topics.png)](docs/captures/16_sortie_source_topics.png)

**dashboard_ecole_sn.png**

-2(basename docs/captures/dashboard_ecole_sn.png)](docs/captures/dashboard_ecole_sn.png)

