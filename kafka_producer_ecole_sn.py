# kafka_producer_ecole_sn.py — Simulateur notes + absences élèves
from kafka import KafkaProducer
import json, random, time, uuid
from datetime import datetime
import numpy as np
from faker import Faker

fake = Faker('fr_FR')
random.seed(42); np.random.seed(42)
ACADEMIES  = ['DAKAR','THIES','KAOLACK','ZIGUINCHOR','SAINT_LOUIS','LOUGA','TAMBACOUNDA']
MATIERES   = ['MATHS','FRANCAIS','SCIENCES','HISTOIRE_GEO','ANGLAIS','EPS','SVT']
NIVEAUX    = ['6EME','5EME','4EME','3EME','2NDE','1ERE','TERMINALE']
TYPES_ETAB = ['PUBLIC_RURAL','PUBLIC_URBAIN','PRIVE_LAIQUE','FRANCO_ARABE']

# Facteurs de risque de décrochage par type d'établissement
RISK_FACTOR = {'PUBLIC_RURAL':0.6,'PUBLIC_URBAIN':0.3,'PRIVE_LAIQUE':0.1,'FRANCO_ARABE':0.4}

producer = KafkaProducer(bootstrap_servers=['kafka:9092'],
    value_serializer=lambda v: json.dumps(v, ensure_ascii=False).encode())

def gen_note():
    """Génère une note d'élève (avec nom et prénom, qui seront supprimés par Spark)."""
    academie = random.choice(ACADEMIES)
    type_etab = random.choice(TYPES_ETAB)
    risk = RISK_FACTOR[type_etab]
    # Élève à risque : notes plus basses
    note_base = 6.5 if random.random() < risk else 12.0
    return {
        'eleve_id': f'ELV_{uuid.uuid4().hex[:10].upper()}',  # Sera anonymisé
        'nom': fake.last_name(),                             # Sera supprimé
        'prenom': fake.first_name(),                         # Sera supprimé
        'academie': academie,
        'type_etab': type_etab,
        'niveau': random.choice(NIVEAUX),
        'matiere': random.choice(MATIERES),
        'note': round(max(0, min(20, np.random.normal(note_base, 3))), 1),
        'trimestre': random.choice([1, 2, 3]),
        'annee': datetime.utcnow().year,
        'timestamp': datetime.utcnow().strftime('%Y-%m-%dT%H:%M:%SZ'),
    }

def gen_absence():
    """Génère les absences d'une semaine pour un élève."""
    academie = random.choice(ACADEMIES)
    return {
        'eleve_id': f'ELV_{uuid.uuid4().hex[:10].upper()}',
        'academie': academie,
        'nb_absences_sem': random.choices([0,1,2,3,5,10], weights=[40,25,15,10,7,3])[0],
        'justifiees': random.choice([True, False]),
        'semaine': datetime.utcnow().isocalendar()[1],
        'timestamp': datetime.utcnow().strftime('%Y-%m-%dT%H:%M:%SZ'),
    }

if __name__ == '__main__':
    print('Simulateur Ecole-SN démarré...')
    while True:
        for _ in range(5): producer.send('ecole_notes_raw', gen_note())
        producer.send('ecole_absences_raw', gen_absence())
        producer.flush(); time.sleep(3)