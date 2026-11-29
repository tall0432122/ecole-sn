# test_recommandations.py — Tests pytest des recommandations
import sys
sys.path.insert(0, 'dags')
from recommandations import recommander


def test_classe_tres_faible_recoit_du_soutien():
    assert 'soutien' in recommander('PUBLIC_RURAL', '4EME', 5.5).lower()


def test_rural_mentionne_les_parents():
    assert 'APE' in recommander('PUBLIC_RURAL', '4EME', 8.0)


def test_franco_arabe_mentionne_la_passerelle():
    assert 'passerelle' in recommander('FRANCO_ARABE', '4EME', 8.0)


def test_troisieme_prepare_le_bfem():
    assert 'BFEM' in recommander('PUBLIC_URBAIN', '3EME', 8.0)


def test_absences_elevees_contacter_les_familles():
    assert 'absents' in recommander('PRIVE_LAIQUE', '4EME', 12.0, abs_moy=3)


def test_toujours_un_texte_non_vide():
    assert len(recommander('PRIVE_LAIQUE', '4EME', 15.0)) > 0