-- hive_setup.sql — Tables Hive Ecole-SN
CREATE DATABASE IF NOT EXISTS ecole_sn COMMENT 'Éducation Sénégal — UADB 2025';
USE ecole_sn;

-- Notes anonymisées (pas de nom, pas de prénom)
-- EXTERNAL : Spark écrit les fichiers ORC dans /opt/data, Hive les lit
DROP TABLE IF EXISTS notes_anonymisees;
CREATE EXTERNAL TABLE IF NOT EXISTS notes_anonymisees (
    eleve_id_secure STRING, academie STRING, type_etab STRING,
    niveau STRING, matiere STRING, note DOUBLE,
    trimestre INT, annee INT, ingestion_ts TIMESTAMP
) PARTITIONED BY (academie_part STRING)
STORED AS ORC
LOCATION 'file:///opt/data/notes_anonymisees'
TBLPROPERTIES ('orc.compress'='SNAPPY');

-- Les 7 académies du projet (une partition par académie)
ALTER TABLE notes_anonymisees ADD IF NOT EXISTS
    PARTITION (academie_part='DAKAR') PARTITION (academie_part='THIES')
    PARTITION (academie_part='KAOLACK') PARTITION (academie_part='ZIGUINCHOR')
    PARTITION (academie_part='SAINT_LOUIS') PARTITION (academie_part='LOUGA')
    PARTITION (academie_part='TAMBACOUNDA');


-- Résultats BFEM / Bac par académie
CREATE TABLE IF NOT EXISTS resultats_bfem_bac (
    academie STRING, annee INT, type_examen STRING,
    nb_candidats INT, nb_admis INT, taux_reussite DOUBLE,
    taux_predit DOUBLE
) STORED AS ORC;

-- Vue : Taux de réussite par académie et type d'établissement
CREATE OR REPLACE VIEW vue_academies_performance AS
SELECT academie, type_etab, niveau,
    AVG(COALESCE(note,0)) AS note_moyenne,
    COUNT(eleve_id_secure) AS nb_eleves,
    SUM(CASE WHEN note < 7 THEN 1 ELSE 0 END) * 100.0 / COUNT(*) AS pct_eleves_risque,
    SUM(CASE WHEN note < 10 THEN 1 ELSE 0 END) * 100.0 / COUNT(*) AS pct_sous_moyenne
FROM notes_anonymisees
WHERE annee = YEAR(CURRENT_DATE())
GROUP BY academie, type_etab, niveau
ORDER BY pct_eleves_risque DESC;

-- Vue : Classes nécessitant une intervention urgente
CREATE OR REPLACE VIEW vue_classes_urgence AS
SELECT academie, type_etab, niveau,
    AVG(note) AS note_moy,
    COUNT(*) AS nb_obs
FROM notes_anonymisees
WHERE annee = YEAR(CURRENT_DATE())
GROUP BY academie, type_etab, niveau
HAVING AVG(note) < 7.0
ORDER BY note_moy ASC;