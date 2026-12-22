"""Effectifs CITP des sommaires annuels : fonctions réelles de l'étape 08, sans MinIO."""
import ast
from pathlib import Path

import polars as pl
import pytest

ETAPE_08 = (Path(__file__).resolve().parents[1] / "src" / "pipeline"
            / "08_creation_fichier_excel_avec_sommaire.py")


def charger_fonctions(**tables):
    """Charge les fonctions de l'étape 08 sans exécuter le script (qui lit MinIO)."""
    arbre = ast.parse(ETAPE_08.read_text(encoding="utf-8"))
    arbre.body = [n for n in arbre.body if isinstance(n, ast.FunctionDef)
                  and n.name in {"stat_pondere", "stats_groupe", "agreger_par",
                                 "effectif_mensuel_moyen", "calculer_stats"}]
    noms = ["dt_citp", "dt_grade", "dt_sexe_trimestre_m1", "dt_grade_sexe",
            "dt_bareme_m1", "dt_bareme", "dt_bareme_sexe"]
    noms += [f"dt_{t}_{m}" for t in ("citp", "grade", "sexe", "bareme", "sexe_trimestre")
             for m in ("m2", "m3")]
    espace = {"pl": pl, **dict.fromkeys(noms), **tables}
    exec(compile(arbre, str(ETAPE_08), "exec"), espace)
    return espace


def table_citp(facteur=1):
    # (année, mois, code, grand groupe, effectif, revenu)
    lignes = [
        (2024, 1, "2310", 2, 100, 400.0),
        (2024, 1, "2320", 2, 300, 200.0),
        (2024, 2, "2310", 2, 200, 400.0),   # 2320 absent en février
        (2024, 1, "5411", 5, 50, 100.0),
        (2025, 1, "2310", 2, 999, 900.0),   # autre année : ignorée
    ]
    return pl.DataFrame(
        [(a, m, c, g, e * facteur, r, r, r) for a, m, c, g, e, r in lignes],
        schema=["ANNEE", "MOIS_NUM", "Code_CITP", "GRAND_GROUPE", "Effectif",
                "Revenu_moyen", "Revenu_p25", "Revenu_p75"],
        orient="row",
    )


@pytest.fixture
def stats():
    f = charger_fonctions(dt_citp=table_citp(), dt_citp_m2=table_citp(2),
                          dt_citp_m3=table_citp(3))
    return f["calculer_stats"](2024)["stats_citp"]


@pytest.mark.parametrize("methode, facteur", [("m1", 1), ("m2", 2), ("m3", 3)])
def test_effectif_somme_les_metiers_puis_moyenne_les_mois(stats, methode, facteur):
    # janvier : 100 + 300 = 400 ; février : 200 ; moyenne = 300
    assert stats[2][f"eff_{methode}"] == 300 * facteur
    assert stats[5][f"eff_{methode}"] == 50 * facteur


def test_groupe_absent_a_zero(stats):
    assert stats[9]["eff_m1"] == 0


def test_revenu_et_nombre_de_metiers_inchanges(stats):
    # (100*400 + 300*200 + 200*400) / 600 = 300
    assert stats[2]["rev_m1"] == 300
    assert stats[2]["nb_metiers"] == 2
