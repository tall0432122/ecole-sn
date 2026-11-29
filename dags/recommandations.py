# dags/recommandations.py — Recommandations de soutien scolaire (contexte Sénégal)

def recommander(type_etab, niveau, note_moy, abs_moy=None):
    """Retourne une recommandation concrète selon le type d'établissement,
    le niveau et la situation de la classe."""
    conseils = []

    # 1. Selon la note moyenne de la classe
    if note_moy is not None and note_moy < 7:
        conseils.append("Cours de soutien scolaire en maths et en français (2 séances par semaine)")
    elif note_moy is not None and note_moy < 10:
        conseils.append("Tutorat entre élèves : les meilleurs aident les élèves en difficulté")

    # 2. Selon le type d'établissement
    contexte = {
        'PUBLIC_RURAL': "Associer l'association des parents d'élèves (APE) et prévoir cantine et transport pour limiter les abandons",
        'PUBLIC_URBAIN': "Créer des groupes de niveau pour mieux suivre les classes chargées",
        'FRANCO_ARABE': "Prévoir une passerelle de renforcement en français avec le programme national",
        'PRIVE_LAIQUE': "Proposer un suivi individuel par le directeur des études",
    }
    if type_etab in contexte:
        conseils.append(contexte[type_etab])

    # 3. Selon les examens à préparer
    if niveau == '3EME':
        conseils.append("Préparer le BFEM avec des épreuves blanches")
    elif niveau == 'TERMINALE':
        conseils.append("Préparer le Bac avec des épreuves blanches")

    # 4. Selon les absences (si on les connaît)
    if abs_moy is not None and abs_moy >= 2:
        conseils.append("Contacter les familles des élèves souvent absents")

    return ' | '.join(conseils) if conseils else "Aucune action urgente : continuer le suivi"