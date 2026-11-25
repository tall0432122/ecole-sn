# schemas.py — Schémas Pandera Ecole-SN
# Validation stricte des notes anonymisées (protection renforcée des mineurs)
from pandera import Column, Check, DataFrameSchema

ACADEMIES  = ['DAKAR', 'THIES', 'KAOLACK', 'ZIGUINCHOR', 'SAINT_LOUIS', 'LOUGA', 'TAMBACOUNDA']
MATIERES   = ['MATHS', 'FRANCAIS', 'SCIENCES', 'HISTOIRE_GEO', 'ANGLAIS', 'EPS', 'SVT']
NIVEAUX    = ['6EME', '5EME', '4EME', '3EME', '2NDE', '1ERE', 'TERMINALE']
TYPES_ETAB = ['PUBLIC_RURAL', 'PUBLIC_URBAIN', 'PRIVE_LAIQUE', 'FRANCO_ARABE']

# strict=True : toute colonne en trop (nom, prénom, eleve_id en clair...)
# fait échouer la validation. Aucune donnée personnelle ne peut passer.
schema_notes_anonymisees = DataFrameSchema(
    {
        # SHA-256 = exactement 64 caractères hexadécimaux
        'eleve_id_secure': Column(str, Check.str_matches(r'^[0-9a-f]{64}$')),
        'academie':      Column(str, Check.isin(ACADEMIES)),
        'type_etab':     Column(str, Check.isin(TYPES_ETAB)),
        'niveau':        Column(str, Check.isin(NIVEAUX)),
        'matiere':       Column(str, Check.isin(MATIERES)),
        'note':          Column(float, Check.in_range(0, 20)),
        'trimestre':     Column(int, Check.isin([1, 2, 3])),
        'annee':         Column(int, Check.in_range(2020, 2100)),
        'ingestion_ts':  Column('datetime64[ns]'),
        'academie_part': Column(str, Check.isin(ACADEMIES)),
    },
    strict=True,
    coerce=True,
)