# test_schemas.py — Tests pytest des schémas Pandera
import pandas as pd
import pytest
from pandera.errors import SchemaError
from schemas import schema_notes_anonymisees


def une_ligne_valide():
    """Une note anonymisée correcte (sert de base à tous les tests)."""
    return pd.DataFrame([{
        'eleve_id_secure': 'a' * 64, 'academie': 'DAKAR', 'type_etab': 'PUBLIC_RURAL',
        'niveau': '3EME', 'matiere': 'MATHS', 'note': 12.5, 'trimestre': 1,
        'annee': 2026, 'ingestion_ts': pd.Timestamp('2026-11-25 10:00:00'),
        'academie_part': 'DAKAR',
    }])


def test_ligne_valide_passe():
    schema_notes_anonymisees.validate(une_ligne_valide())


def test_note_trop_grande_refusee():
    df = une_ligne_valide()
    df['note'] = 25.0
    with pytest.raises(SchemaError):
        schema_notes_anonymisees.validate(df)


def test_academie_inconnue_refusee():
    df = une_ligne_valide()
    df['academie'] = 'PARIS'
    with pytest.raises(SchemaError):
        schema_notes_anonymisees.validate(df)


def test_nom_refuse_protection_mineurs():
    df = une_ligne_valide()
    df['nom'] = 'Diop'          # donnée personnelle : doit être refusée
    with pytest.raises(SchemaError):
        schema_notes_anonymisees.validate(df)


def test_id_en_clair_refuse():
    df = une_ligne_valide()
    df['eleve_id'] = 'ELV_ABC123'   # identifiant en clair : doit être refusé
    with pytest.raises(SchemaError):
        schema_notes_anonymisees.validate(df)


def test_id_secure_pas_un_sha256_refuse():
    df = une_ligne_valide()
    df['eleve_id_secure'] = 'ELV_ABC123'   # pas un SHA-256 de 64 caractères
    with pytest.raises(SchemaError):
        schema_notes_anonymisees.validate(df)