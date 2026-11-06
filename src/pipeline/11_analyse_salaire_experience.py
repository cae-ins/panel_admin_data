# ============================================================
# PANEL ADMIN — ÉTAPE 11 : SALAIRE DÉSAGRÉGÉ PAR ANNÉES D'EXPÉRIENCE
# ============================================================
# Désagrège le salaire par tranches d'années d'expérience
# (classes de 5 ans) calculées depuis la date de prise de service corrigée.
#
#   annees_experience = (période d'observation − prise_service) / 365,25
#
# Ventilations produites : global, année, sexe, situation matrimoniale,
# grade et CITP.
# Deux analyses ciblent les années d'expérience révolues 10 et 15, par année
# et par trimestre de paie. L'expérience est recalculée à chaque mois de paie :
# « Par année » fait la moyenne de tous les mois de l'année (12 mois si l'année
# est complète), « Par trimestre » celle des 3 mois du trimestre (T4 = octobre
# à décembre), sur les agents ayant 10 (15) ans révolus au mois de la paie.
#
# Sources : panel_trajectoire_clean.parquet (expérience corrigée) et
#           base_avec_statut_corrigee.parquet (salaires et statuts après 07a).
# Exclusions communes M1/M2 : barèmes GREFFE, MAGISTRAT,
# CORPS DIPL et CORPS PREF (les paramilitaires sont conservés ;
# la police est déjà retirée en étape 07).
# Organisme 59 : exclu de tous les calculs (retiré dès l'étape 07).
# Mêmes critères que 07b : années de la sortie 07a (2024 et suivantes),
# sexe = SEXE_STD (Homme / Femme), quartiles P25/P75 « nearest ».
# Ordre de lancement : 06 → 10 → 07 → 07a → 07b → 08 → 11.
# Sortie  : s3://staging/panel_admin/exports_gold/salaire_experience.xlsx
#
# Structure du classeur produit :
#   SOMMAIRE        — définitions M1/M2 + navigation cliquable
#   Métadonnées     — méthode, périmètre, exclusions
#   8 feuilles     — 6 ventilations et 2 analyses d'expérience ciblée
#                     classes de 5 ans : [0-5[, [5-10[, … [40-45[, [45+
#
# VARIABLES SALAIRE (cf. 07b_calcul_indicateurs.py)
# -------------------------------------------------
#   M1 = montant_brut_sans_ind_sans_alloc (après imputation de l'étape 07a)
#        Population « Statut = Conforme au barème » ; codes postes
#        124+228+271+425 ; HORS indemnités et HORS allocation familiale (421).
#   M2 = montant_brut_total (après 07a), tous codes postes — comme 07b.
#        Population « Statut_Total = Conforme au barème » ; ce statut est
#        calculé en étape 07 sur montant_brut_controle_m2 (brut total hors
#        codes 461 à 464) : les codes 461 à 464 servent au contrôle seulement.
#
# Usage :
#   python 11_analyse_salaire_experience.py            # réutilise le cache local si à jour
#   python 11_analyse_salaire_experience.py --force    # reconstruit le cache
#   python 11_analyse_salaire_experience.py --sans-upload  # vérification locale
#
# Dépendances :
#   pip install polars boto3 python-dotenv openpyxl pyarrow
# ============================================================

import argparse
import datetime
import os
import tempfile
import time
from pathlib import Path

from dotenv import load_dotenv, find_dotenv
import boto3
from botocore.client import Config
import polars as pl
from openpyxl import Workbook
from openpyxl.styles import Font, PatternFill, Alignment
from openpyxl.worksheet.table import Table, TableStyleInfo
from openpyxl.utils import get_column_letter

# Cherche .env dans le dossier courant puis en remontant les parents
load_dotenv(find_dotenv(usecwd=True))

# ============================================================
# CONFIGURATION
# ============================================================

MINIO_ENDPOINT   = os.getenv("MINIO_ENDPOINT",   "http://192.168.1.230:30137")
MINIO_ACCESS_KEY = os.getenv("MINIO_ACCESS_KEY", "")
MINIO_SECRET_KEY = os.getenv("MINIO_SECRET_KEY", "")

BUCKET_GOLD    = os.getenv("BUCKET_GOLD", "gold")
BUCKET_STAGING = os.getenv("BUCKET_STAGING", "staging")

KEY_PANEL      = "panel_admin/trajectoire-pro/panel_trajectoire_clean.parquet"
KEY_STATUTS    = "panel_admin/base_avec_statut_corrigee.parquet"
KEY_PANEL_ANNEE = "panel_admin/panel_{annee}.parquet"   # panels bruts de l'étape 06 (option --ps-notebook)
PREFIX_EXPORTS = "panel_admin/exports_gold"
OUTPUT_KEY     = f"{PREFIX_EXPORTS}/salaire_experience.xlsx"

ANNEE_DEBUT     = 2024       # période d'analyse : ANNEE_DEBUT et après
ANNEES: list[int] = []       # années de la sortie 07a ≥ ANNEE_DEBUT, lues au lancement
CLASSES_LARGEUR = [5]        # classes de 5 ans uniquement
CLASSE_PLAFOND  = 45         # au-delà : "45+"
DAYS_PER_YEAR   = 365.25
BAREMES_EXCLUS  = ("GREFFE", "MAGISTRAT", "CORPS DIPL", "CORPS PREF")

OUTDIR   = Path("analyse_experience_out")   # copie locale (inspection)
CACHE    = OUTDIR / "_cache_trajectoire_statuts_v4_trimestre.parquet"
FICHIER_XLSX = OUTDIR / "salaire_experience.xlsx"

# Option --ps-notebook : méthode du notebook Traiment_Data_Solde_1 (src/research/nb) —
# prise de service lue sur la paie la plus récente de l'agent (au lieu de la date
# modale de l'étape 10) et ancienneté arrondie à 2 décimales. Sorties séparées.
PS_NOTEBOOK = False
SUFFIXE_PS_NOTEBOOK = "_ps_notebook"

METRIQUES = {
    "M1_sans_alloc": "m1",   # montant_brut_sans_ind_sans_alloc
    "M2_brut_total": "m2",   # montant_brut_total corrigé en 07a (comme 07b)
}
_COLS_NUMERIQUES_ORDRE = ("n_obs", "n_agents", "salaire_moyen", "salaire_median",
                           "p25", "p75", "min", "max")
# Colonnes de groupe gardées en entier (les autres sont converties en texte)
_GROUPES_ENTIERS = ("annee", "trimestre")

LIB_METRIQUE = {
    "M1_sans_alloc": "M1 — montant_brut_sans_ind_sans_alloc  (hors indemnités, hors allocation familiale)",
    "M2_brut_total": "M2 — montant_brut_total  (tous codes postes)",
}

# Ventilations : (nom de feuille, colonnes de groupe, description, section)
GROUPES = [
    ("Global",                   [],                          "Toutes populations confondues",                 "Synthèse"),
    ("ParAnnee",                 ["annee"],                   "Par année d'observation",                       "Évolution dans le temps"),
    ("ParSexe",                  ["sexe"],                    "Par sexe",                                      "Démographie"),
    ("ParSituationMatrimoniale", ["situation_matrimoniale"],  "Par situation matrimoniale",                    "Démographie"),
    ("ParGrade",                 ["GRADE"],                   "Par grade normalisé",                           "Grade"),
    ("ParCITP",                  ["Code_CITP", "Metier_CITP"], "Par code et libellé CITP (métier)",             "Classification CITP"),
]

# ============================================================
# CLIENT S3
# ============================================================

if not all([MINIO_ENDPOINT, MINIO_ACCESS_KEY, MINIO_SECRET_KEY]):
    raise SystemExit(
        "❌ Identifiants MinIO introuvables.\n"
        "   Créez un fichier .env dans le dossier du script (voir .env.example) :\n"
        "     MINIO_ENDPOINT, MINIO_ACCESS_KEY, MINIO_SECRET_KEY\n"
        "   ou exportez ces variables d'environnement avant de relancer."
    )

s3 = boto3.client(
    "s3",
    endpoint_url          = MINIO_ENDPOINT,
    aws_access_key_id     = MINIO_ACCESS_KEY,
    aws_secret_access_key = MINIO_SECRET_KEY,
    config                = Config(
        signature_version = "s3v4",
        retries           = {"max_attempts": 5, "mode": "adaptive"},
        connect_timeout   = 30,
        read_timeout      = 300,
    ),
    region_name = "us-east-1",
    verify      = False,
)

# ============================================================
# OUTILS POLARS
# ============================================================

def parse_date_multi(col: str) -> pl.Expr:
    s = pl.col(col).cast(pl.Utf8, strict=False)
    return pl.coalesce([
        s.str.to_date("%Y-%m-%d", strict=False),
        s.str.to_date("%d/%m/%Y", strict=False),
        s.str.to_date("%d-%m-%Y", strict=False),
        s.str.to_date("%Y/%m/%d", strict=False),
        s.str.to_date("%d.%m.%Y", strict=False),
        s.str.to_datetime(strict=False).cast(pl.Date),
    ])


def plafond(largeur: int) -> int:
    return (CLASSE_PLAFOND // largeur) * largeur


def expr_classe(largeur: int) -> pl.Expr:
    haut = plafond(largeur)
    borne = ((pl.col("annees_experience") / largeur).floor() * largeur).clip(0, haut)
    return (
        pl.when(borne >= haut)
          .then(pl.lit(f"{haut}+"))
          .otherwise(pl.format("{} - {}", borne.cast(pl.Int32), (borne + largeur).cast(pl.Int32)))
    )


def expr_borne_inf(largeur: int) -> pl.Expr:
    return ((pl.col("annees_experience") / largeur).floor() * largeur).clip(0, plafond(largeur))


# ============================================================
# TÉLÉCHARGEMENT + CACHE LOCAL COMPACT
# ============================================================

def telecharger_source(key: str, nom_local: str) -> Path:
    """Télécharge une sortie existante du pipeline Gold."""
    info = s3.head_object(Bucket=BUCKET_GOLD, Key=key)
    taille = info["ContentLength"]
    tmp = Path(tempfile.gettempdir()) / nom_local
    print(f"  Téléchargement de s3://{BUCKET_GOLD}/{key}  ({taille/1024**2:.1f} MB)")
    t0 = time.time()
    s3.download_file(BUCKET_GOLD, key, str(tmp))
    print(f"  ✓ Téléchargé en {time.time()-t0:.1f}s → {tmp}")
    return tmp


def parse_date_notebook(col: str) -> pl.Expr:
    """Lecture des dates du notebook Traiment_Data_Solde_1 (_clean_dates_generic) :
    formats texte, dates nulles (00/00/0000) écartées, numéros de série Excel convertis."""
    s = pl.col(col).cast(pl.Utf8, strict=False).str.strip_chars()
    serie = s.cast(pl.Float64, strict=False)
    excel = (pl.when(serie.is_between(1, 60000))
               .then(pl.lit(datetime.date(1899, 12, 30)) + pl.duration(days=serie.floor().cast(pl.Int64))))
    return pl.coalesce([parse_date_multi(col), excel])


def prise_service_recente(chemins_bruts: list[Path]) -> pl.LazyFrame:
    """Prise de service lue sur la paie la plus récente de chaque matricule (méthode du notebook).
    Plusieurs lignes le même dernier mois (multi-postes) : la plus ancienne date est retenue."""
    brut = pl.concat([pl.scan_parquet(str(p)).select(["matricule", "annee", "mois", "prise_service"])
                      for p in chemins_bruts])
    derniere = (brut.with_columns(pl.col("matricule").cast(pl.Utf8),
                                  (pl.col("annee").cast(pl.Int32) * 100 + pl.col("mois").cast(pl.Int32)).alias("_am"))
                    .filter(pl.col("_am") == pl.col("_am").max().over("matricule"))
                    .with_columns(parse_date_notebook("prise_service").alias("_ps_recente")))
    ex_aequo = (derniere.group_by("matricule").agg(pl.col("_ps_recente").drop_nulls().n_unique().alias("k"))
                .filter(pl.col("k") > 1).select(pl.len()).collect().item())
    print(f"    Prise de service « paie la plus récente » : {ex_aequo:,} matricules avec plusieurs "
          "dates le dernier mois (la plus ancienne est retenue)")
    return (derniere.group_by("matricule")
                    .agg(pl.col("_ps_recente").min().cast(pl.Utf8).alias("_ps_recente")))


def construire_cache(chemin_parquet: Path, chemin_statuts: Path,
                     ps_recente: pl.LazyFrame | None = None) -> None:
    OUTDIR.mkdir(parents=True, exist_ok=True)
    t0 = time.time()

    statuts = pl.scan_parquet(str(chemin_statuts))
    noms_statuts = statuts.collect_schema().names()
    colonnes_requises = {"matricule", "mois_annee", "annee", "bareme", "Statut", "Statut_Total",
                        "SEXE_STD", "montant_brut_sans_ind_sans_alloc", "montant_brut_total"}
    manquantes = colonnes_requises - set(noms_statuts)
    if manquantes:
        raise ValueError(
            f"Colonnes absentes de {KEY_STATUTS} : {sorted(manquantes)}. "
            "Relancer les étapes 06, 07 et 07a."
        )

    # Organisme 59 : déjà retiré en étape 07 ; filtre conservé par sécurité.
    col_org = next((c for c in ("CODE_ORGANISME", "code_organisme", "organisme")
                    if c in noms_statuts), None)
    if col_org:
        org_expr = pl.col(col_org).cast(pl.Utf8).fill_null("(NC)").alias("_organisme")
    else:
        org_expr = pl.lit("(NC)", dtype=pl.Utf8).alias("_organisme")
        print("    ⚠️  Colonne organisme absente — exclusion de 59 impossible (M2)", flush=True)

    annees_panel = set(pl.scan_parquet(str(chemin_parquet))
                      .filter(pl.col("annee").is_in(ANNEES))
                      .select(pl.col("annee").unique()).collect().get_column("annee").to_list())
    annees_statuts = set(statuts.select(pl.col("annee").unique())
                         .collect().get_column("annee").to_list())
    annees_absentes = sorted(annees_panel - annees_statuts)
    if annees_absentes:
        raise ValueError(
            f"Statuts absents pour les années {annees_absentes} dans {KEY_STATUTS}. "
            "Relancer les étapes 07 et 07a sur toutes les années avant l'étape 11."
        )

    cles = ["matricule", "mois_annee"]
    doublons = (statuts.group_by(cles).agg(pl.len().alias("n"))
                .filter(pl.col("n") > 1).select(pl.len()).collect().item())
    if doublons:
        raise ValueError(f"{KEY_STATUTS} contient {doublons:,} clés agent-mois dupliquées")

    n_statuts = statuts.select(pl.len()).collect().item()
    statuts = statuts.select([
        pl.col("matricule").cast(pl.Utf8),
        pl.col("mois_annee").cast(pl.Utf8),
        pl.col("bareme").cast(pl.Utf8).str.strip_chars().str.to_uppercase().alias("_bareme_filtre"),
        pl.col("Statut"), pl.col("Statut_Total"),
        pl.col("SEXE_STD").cast(pl.Utf8).alias("_sexe_std"),
        pl.col("montant_brut_sans_ind_sans_alloc").cast(pl.Float64).alias("m1"),
        pl.col("montant_brut_total").cast(pl.Float64).alias("m2"),
        org_expr,
    ])
    jointure = (
        pl.scan_parquet(str(chemin_parquet))
        .filter(pl.col("annee").is_in(ANNEES))
        .with_columns([
            pl.col("matricule").cast(pl.Utf8),
            pl.col("mois_annee").cast(pl.Utf8),
        ])
        .join(statuts, on=cles, how="inner")
    )
    exclus = (jointure
              .filter(pl.col("_bareme_filtre").is_in(BAREMES_EXCLUS))
              .group_by("_bareme_filtre").agg(pl.len().alias("n_obs"))
              .sort("_bareme_filtre").collect())
    print(f"    Observations agent-mois exclues par barème : {exclus['n_obs'].sum():,}")
    for ligne in exclus.iter_rows(named=True):
        print(f"      {ligne['_bareme_filtre']}: {ligne['n_obs']:,}")

    if ps_recente is not None:
        # Méthode du notebook : la prise de service de la paie la plus récente remplace la date modale (étape 10)
        jointure = (jointure.join(ps_recente, on="matricule", how="left")
                    .with_columns(pl.col("_ps_recente").alias("prise_service")).drop("_ps_recente"))
    anciennete = (pl.col("_periode") - pl.col("_ps_dt")).dt.total_days() / DAYS_PER_YEAR
    if ps_recente is not None:
        anciennete = anciennete.round(2)   # comme build_anciennete_simple du notebook

    lf = (
        jointure
        .filter(~pl.col("_bareme_filtre").is_in(BAREMES_EXCLUS).fill_null(False))
        .with_columns([
            parse_date_multi("prise_service").alias("_ps_dt"),
            pl.date(pl.col("annee").cast(pl.Int32),
                    pl.col("mois").cast(pl.Int32), 1).alias("_periode"),
        ])
        .with_columns(anciennete.cast(pl.Float32).alias("annees_experience"))
        .select([
            pl.col("matricule").cast(pl.Utf8),
            pl.col("annee").cast(pl.Int32),
            ((pl.col("mois").cast(pl.Int32) - 1) // 3 + 1).cast(pl.Int32).alias("trimestre"),
            pl.col("_sexe_std").alias("sexe"),   # Homme / Femme, comme 07b (SEXE_STD de l'étape 07)
            pl.col("annees_experience"),
            pl.col("m1"), pl.col("m2"),
            pl.col("Statut"), pl.col("Statut_Total"),
            pl.col("_organisme"),
            pl.col("GRADE").cast(pl.Utf8),
            pl.col("Code_CITP").cast(pl.Utf8),
            pl.col("Metier_CITP").cast(pl.Utf8),
            pl.col("situation_matrimoniale").cast(pl.Utf8),
        ])
    )

    # sink_parquet : écriture en streaming (mémoire maîtrisée, footer correct)
    lf.sink_parquet(str(CACHE), compression="zstd")

    n = pl.scan_parquet(str(CACHE)).select(pl.len()).collect().item()
    if n == 0:
        CACHE.unlink()
        raise ValueError("Aucune observation retenue après jointure et exclusion des barèmes")
    print(f"  ✓ Cache écrit : {CACHE}  ({n:,} lignes, {time.time()-t0:.1f}s)")
    print(f"    Observations avec statut sans correspondance trajectoire ou hors période : "
          f"{n_statuts - n - exclus['n_obs'].sum():,}")

    n_org59_m1 = (pl.scan_parquet(str(CACHE))
                  .filter((pl.col("_organisme") == "59")
                          & (pl.col("Statut") == "Conforme au barème")
                          & pl.col("m1").is_not_null() & (pl.col("m1") > 0))
                  .select(pl.len()).collect().item())
    n_org59_m2 = (pl.scan_parquet(str(CACHE))
                  .filter((pl.col("_organisme") == "59")
                          & (pl.col("Statut_Total") == "Conforme au barème")
                          & pl.col("m2").is_not_null() & (pl.col("m2") > 0))
                  .select(pl.len()).collect().item())
    print(f"    Organisme 59 exclu des statistiques — M1 : {n_org59_m1:,} obs, M2 : {n_org59_m2:,} obs")


def statistiques_qualite(chemin_parquet: Path) -> None:
    lf = pl.scan_parquet(str(chemin_parquet)).filter(pl.col("annee").is_in(ANNEES))
    lf = lf.with_columns([
        parse_date_multi("prise_service").alias("_ps_dt"),
        pl.date(pl.col("annee").cast(pl.Int32),
                pl.col("mois").cast(pl.Int32), 1).alias("_periode"),
    ])
    res = lf.select([
        pl.len().alias("n"),
        pl.col("_ps_dt").is_null().sum().alias("ps_null"),
        ((pl.col("_periode") - pl.col("_ps_dt")).dt.total_days() < 0).sum().alias("exp_neg"),
    ]).collect().row(0, named=True)
    print(f"    lignes ({min(ANNEES)}-{max(ANNEES)}) : {res['n']:,}")
    print(f"    prise_service manquante : {res['ps_null']:,}")
    print(f"    expérience négative (période < prise de service) : {res['exp_neg']:,}")

# ============================================================
# AGRÉGATIONS
# ============================================================

def _aggregats(col_val: str) -> list[pl.Expr]:
    return [
        pl.len().alias("n_obs"),
        pl.col("matricule").n_unique().alias("n_agents"),
        pl.col(col_val).mean().round(0).alias("salaire_moyen"),
        pl.col(col_val).median().round(0).alias("salaire_median"),
        pl.col(col_val).quantile(0.25, interpolation="nearest").round(0).alias("p25"),   # comme 07b
        pl.col(col_val).quantile(0.75, interpolation="nearest").round(0).alias("p75"),
        pl.col(col_val).min().round(0).alias("min"),
        pl.col(col_val).max().round(0).alias("max"),
    ]


def _base_valide(lf: pl.LazyFrame, col_val: str) -> pl.LazyFrame:
    statut = "Statut" if col_val == "m1" else "Statut_Total"
    return (lf
        .filter(pl.col(statut) == "Conforme au barème")
        .filter(pl.col("annees_experience").is_not_null() & (pl.col("annees_experience") >= 0))
        .filter(pl.col(col_val).is_not_null() & (pl.col(col_val) > 0))
        # Organisme 59 exclu de tous les calculs (déjà retiré en 07 ; sécurité).
        .filter(pl.col("_organisme") != "59"))


def tableau_stats(lf: pl.LazyFrame, largeur: int, metrique: str, groupe: list[str]) -> pl.DataFrame:
    col_val = METRIQUES[metrique]
    base = (
        _base_valide(lf, col_val)
        .with_columns(
            [expr_classe(largeur).alias("classe_experience"), expr_borne_inf(largeur).alias("_borne")]
            + [pl.col(c).cast(pl.Utf8).fill_null("(NC)").alias(c)
               for c in groupe if c not in _GROUPES_ENTIERS]
        )
    )
    par = ["_borne", "classe_experience"] + groupe
    tre = ["_borne"] + groupe

    return (
        base
        .group_by(par)
        .agg(_aggregats(col_val))
        .sort(tre)
        .drop("_borne")
        .collect()
    )


def tableau_annee_exacte(lf: pl.LazyFrame, metrique: str, annees: int,
                         groupe: list[str]) -> pl.DataFrame:
    """Années révolues : 10 signifie [10, 11[, 15 signifie [15, 16[."""
    col_val = METRIQUES[metrique]
    base = (_base_valide(lf, col_val)
            .filter((pl.col("annees_experience") >= annees) &
                    (pl.col("annees_experience") < annees + 1)))
    if groupe:
        return (base.with_columns([
                    pl.col(c).cast(pl.Utf8).fill_null("(NC)").alias(c)
                    for c in groupe if c not in _GROUPES_ENTIERS
                ])
                .group_by(groupe).agg(_aggregats(col_val)).sort(groupe).collect())
    return base.select(_aggregats(col_val)).collect()

# ============================================================
# ÉCRITURE EXCEL (SOMMAIRE + FEUILLES)
# ============================================================

ENTETES = {
    "classe_experience": "Classe d'expérience",
    "annee": "Année",
    "trimestre": "Trimestre",
    "sexe": "Sexe",
    "situation_matrimoniale": "Situation matrimoniale",
    "GRADE": "Grade",
    "Code_CITP": "Code CITP",
    "Metier_CITP": "Métier (CITP)",
    "n_obs": "Observations",
    "n_agents": "Agents distincts",
    "salaire_moyen": "Salaire moyen",
    "salaire_median": "Salaire médian",
    "p25": "P25",
    "p75": "P75",
    "min": "Min",
    "max": "Max",
}

_FILL_TITRE  = PatternFill("solid", fgColor="1F4E78")
_FILL_ENTETE = PatternFill("solid", fgColor="2E75B6")
_FILL_SOUS   = PatternFill("solid", fgColor="DDEBF7")
_FONT_TITRE  = Font(color="FFFFFF", bold=True, size=12)
_FONT_ENTETE = Font(color="FFFFFF", bold=True)
_FONT_SOUS   = Font(bold=True, color="1F4E78")
_FONT_LIEN   = Font(color="0563C1", underline="single")
_ALIGN_C     = Alignment(horizontal="center", vertical="center")
_ALIGN_WRAP  = Alignment(wrap_text=True, vertical="top")
_FORMAT_ENTIER = '#,##0'
_COLS_NUMERIQUES = set(_COLS_NUMERIQUES_ORDRE)


def _cell(ws, r, c, v, font=None, fill=None, align=None):
    cell = ws.cell(row=r, column=c, value=v)
    if font:  cell.font = font
    if fill:  cell.fill = fill
    if align: cell.alignment = align
    return cell


def _titre_feuille(ws, texte, n_cols):
    ws.merge_cells(start_row=1, start_column=1, end_row=1, end_column=max(n_cols, 4))
    _cell(ws, 1, 1, texte, font=_FONT_TITRE, fill=_FILL_TITRE, align=_ALIGN_C)
    ws.row_dimensions[1].height = 26


def _lien(ws, r, c, texte, cible):
    cible_safe = cible.replace("'", "''")
    cell = _cell(ws, r, c, texte, font=_FONT_LIEN)
    cell.hyperlink = f"#'{cible_safe}'!A1"


def _ecrire_bloc(ws, r, sous_titre, df, nom_table) -> int:
    n_cols = len(df.columns)
    ws.merge_cells(start_row=r, start_column=1, end_row=r, end_column=max(n_cols, 4))
    _cell(ws, r, 1, sous_titre, font=_FONT_SOUS, fill=_FILL_SOUS,
          align=Alignment(vertical="center", wrap_text=True))
    ws.row_dimensions[r].height = 20
    r += 1
    ligne_entete = r
    for j, c in enumerate(df.columns, start=1):
        _cell(ws, r, j, ENTETES.get(c, c), font=_FONT_ENTETE, fill=_FILL_ENTETE,
              align=Alignment(horizontal="center", vertical="center", wrap_text=True))
    ws.row_dimensions[r].height = 32
    r += 1
    for ligne in df.iter_rows(named=False):
        for j, v in enumerate(ligne, start=1):
            cell = ws.cell(row=r, column=j, value=v)
            if df.columns[j - 1] in _COLS_NUMERIQUES:
                cell.number_format = _FORMAT_ENTIER
                cell.alignment = Alignment(horizontal="right", vertical="center")
        r += 1
    if r > ligne_entete + 1:
        table = Table(displayName=nom_table, ref=f"A{ligne_entete}:{get_column_letter(n_cols)}{r - 1}")
        table.tableStyleInfo = TableStyleInfo(name="TableStyleMedium2", showRowStripes=True)
        ws.add_table(table)
    return r


def _ajuster_largeurs(ws, blocs):
    largeurs = {}
    for _, df in blocs:
        for j, c in enumerate(df.columns, start=1):
            if c in _COLS_NUMERIQUES:
                largeur = 20 if c in {"salaire_moyen", "salaire_median"} else 18
            elif c in _GROUPES_ENTIERS:
                largeur = 12
            elif c == "classe_experience":
                largeur = 22
            else:
                valeurs = df.get_column(c).drop_nulls().head(500).to_list()
                largeur = min(56, max(ENTETES.get(c, c).__len__(),
                                      *(len(str(v)) for v in valeurs)) + 2)
            largeurs[j] = max(largeurs.get(j, 0), largeur)
    for j, largeur in largeurs.items():
        ws.column_dimensions[get_column_letter(j)].width = largeur


def ecrire_feuille_groupe(wb, nom_feuille, titre, description, blocs):
    ws = wb.create_sheet(nom_feuille)
    n_cols = max((len(df.columns) for _, df in blocs), default=4)
    _titre_feuille(ws, titre, n_cols)
    _lien(ws, 2, 1, "← Retour au sommaire", "SOMMAIRE")
    _cell(ws, 3, 1, description, font=Font(italic=True, color="595959"))
    r = 5
    for i, (sous_titre, df) in enumerate(blocs, start=1):
        r = _ecrire_bloc(ws, r, sous_titre, df, f"T{nom_feuille}{i}")
        r += 1
    _ajuster_largeurs(ws, blocs)
    ws.freeze_panes = "B7"
    ws.sheet_view.showGridLines = False
    ws.sheet_properties.pageSetUpPr.fitToPage = True
    ws.page_setup.fitToWidth = 1
    ws.sheet_properties.tabColor = "2E75B6"


def ecrire_sommaire(wb, sections, annees_couvertes):
    ws = wb.create_sheet("SOMMAIRE")
    ws.merge_cells("A1:F1")
    _cell(ws, 1, 1, "SOMMAIRE — Salaire par années d'expérience (classes de 5 ans)",
          font=Font(color="FFFFFF", bold=True, size=14), fill=_FILL_TITRE, align=_ALIGN_C)
    ws.row_dimensions[1].height = 30

    r = 3
    _cell(ws, r, 1, "DÉFINITIONS DES VARIABLES", font=_FONT_SOUS); r += 1
    for cle, lib in [
        ("M1", "montant_brut_sans_ind_sans_alloc — population « Statut conforme (barème) » ; codes postes 124+228+271+425 ; HORS indemnités et HORS allocation familiale (421). Organisme 59 exclu."),
        ("M2", "montant_brut_total après correction 07a (tous codes postes), comme 07b ; population « Statut_Total conforme (barème) », statut jugé sur le brut hors postes 461 à 464. Organisme 59 exclu."),
        ("Expérience", "Calculée depuis la prise_service corrigée du panel trajectoire : (période d'observation − prise_service) / 365,25. Classes de 5 ans ; feuilles 10 et 15 ans : [10, 11[ et [15, 16[."),
        ("Sources", f"s3://{BUCKET_GOLD}/{KEY_PANEL} (expérience) ; s3://{BUCKET_GOLD}/{KEY_STATUTS} (statuts et salaires). Années couvertes : {annees_couvertes}."),
        ("Exclusions", "Observations communes et conformes au barème pour la métrique ; salaires ≤ 0, expérience négative et prise_service manquante exclus ; organisme 59 exclu (M1 et M2)."),
        ("Barèmes exclus", "GREFFE, MAGISTRAT, CORPS DIPL et CORPS PREF sont retirés de toutes les statistiques M1 et M2. Les paramilitaires sont conservés ; la police est retirée en amont (étape 07)."),
    ]:
        _cell(ws, r, 1, cle, font=Font(bold=True))
        _cell(ws, r, 2, lib, align=_ALIGN_WRAP)
        ws.merge_cells(start_row=r, start_column=2, end_row=r, end_column=6)
        ws.row_dimensions[r].height = 30
        r += 1

    r += 1
    _cell(ws, r, 1, "NAVIGATION", font=_FONT_SOUS); r += 1
    for j, h in enumerate(["Section", "Feuille (cliquer)", "Description", "Lignes (M1)"], start=1):
        _cell(ws, r, j, h, font=_FONT_ENTETE, fill=_FILL_ENTETE, align=_ALIGN_C)
    r += 1
    for section, entrees in sections.items():
        _cell(ws, r, 1, section, font=Font(bold=True, color="1F4E78"))
        r += 1
        for nom_feuille, titre, desc, n_lignes in entrees:
            _lien(ws, r, 2, nom_feuille, nom_feuille)
            _cell(ws, r, 3, desc)
            _cell(ws, r, 4, n_lignes, align=_ALIGN_C)
            r += 1
        r += 1
    _cell(ws, r, 1, "Métadonnées", font=Font(bold=True, color="1F4E78")); r += 1
    _lien(ws, r, 2, "Métadonnées", "Métadonnées")
    _cell(ws, r, 3, "Méthode, périmètre, exclusions, unités")
    r += 1

    ws.column_dimensions["A"].width = 26
    ws.column_dimensions["B"].width = 26
    ws.column_dimensions["C"].width = 62
    ws.column_dimensions["D"].width = 14
    ws.freeze_panes = "A3"
    ws.sheet_view.showGridLines = False
    ws.sheet_properties.tabColor = "1F4E78"


def ecrire_metadonnees(wb, annees_couvertes):
    ws = wb.create_sheet("Métadonnées")
    _titre_feuille(ws, "MÉTADONNÉES", 4)
    _lien(ws, 2, 1, "← Retour au sommaire", "SOMMAIRE")
    lignes = [
        ("M1", "Méthodo 1 — Population « Statut conforme (barème) ». Variable : montant_brut_sans_ind_sans_alloc (codes postes 124+228+271+425, hors allocation familiale 421). Organisme 59 exclu."),
        ("M2", "Méthodo 2 — Population « Statut_Total conforme (barème) ». Variable : montant_brut_total après 07a (tous codes postes), comme 07b. Statut_Total est calculé en amont (étape 07) sur le brut hors postes 461 à 464 ; ces postes servent au contrôle seulement. Organisme 59 exclu (M1 et M2)."),
        ("Sexe", "SEXE_STD de l'étape 07 (Homme / Femme), identique à 07b."),
        ("Quartiles", "P25 et P75 calculés avec la méthode « nearest », comme 07b."),
        ("Sources", f"s3://{BUCKET_GOLD}/{KEY_PANEL} (prise_service corrigée) ; s3://{BUCKET_GOLD}/{KEY_STATUTS} (statuts et montants après imputation 07a). Jointure matricule × mois_annee ; seules les périodes communes sont analysées. Sortie : s3://{BUCKET_STAGING}/{OUTPUT_KEY}."),
        ("Années couvertes", annees_couvertes),
        ("Calcul expérience", "annees_experience = (période d'observation − prise_service corrigée) / 365,25 ; classement dans la tranche de 5 ans inférieure. L'indicateur anciennete_a_la_periode arrondi du panel n'est pas utilisé pour les seuils exacts."),
        ("Classes (5 ans)", "[0-5[, [5-10[, [10-15[, [15-20[, [20-25[, [25-30[, [30-35[, [35-40[, [40-45[, [45+."),
        ("Exclusions M1", "Statut différent de « Conforme au barème » ; organisme 59 ; montant_brut_sans_ind_sans_alloc ≤ 0 ou null."),
        ("Exclusions M2", "Statut_Total différent de « Conforme au barème » ; organisme 59 ; montant_brut_total ≤ 0 ou null."),
        ("Barèmes exclus", "GREFFE, MAGISTRAT, CORPS DIPL et CORPS PREF ; exclusion commune à M1 et M2 avant les agrégations. Paramilitaires conservés ; police retirée en étape 07."),
        ("Expérience négative", "période < prise de service → exclues du calcul."),
        ("prise_service manquante", "exclue du calcul d'expérience."),
        ("Statistiques", "n_obs = observations (agent-mois) ; n_agents = matricules distincts du groupe ; salaire moyen/médian, P25, P75, min, max (FCFA)."),
        ("10 et 15 ans", "Expérience en années révolues : 10 ans = [10, 11[, 15 ans = [15, 16[. Les statistiques suivent les mêmes exclusions et unités que les autres feuilles."),
        ("Période", "L'expérience est recalculée à chaque mois de paie ; un agent n'est compté que les mois où il a 10 (15) ans révolus. « Par année » = moyenne de tous les mois de paie de l'année (12 mois si l'année est complète, pas une valeur de fin d'année) ; « Par trimestre » = moyenne des 3 mois du trimestre (T1 = janvier-mars, …, T4 = octobre-décembre)."),
    ]
    if PS_NOTEBOOK:
        lignes.append(("Prise de service", "Option --ps-notebook : date lue sur la paie la plus récente de l'agent (panels bruts de l'étape 06, dates nulles écartées, numéros de série Excel convertis), au lieu de la date modale de l'étape 10 ; ancienneté arrondie à 2 décimales (méthode du notebook Traiment_Data_Solde_1)."))
    r = 4
    for cle, val in lignes:
        _cell(ws, r, 1, cle, font=Font(bold=True))
        _cell(ws, r, 2, val, align=_ALIGN_WRAP)
        ws.merge_cells(start_row=r, start_column=2, end_row=r, end_column=6)
        ws.row_dimensions[r].height = 30
        r += 1
    ws.column_dimensions["A"].width = 24
    ws.column_dimensions["B"].width = 100
    ws.sheet_view.showGridLines = False
    ws.sheet_properties.tabColor = "8EA9C1"


def exporter(blocs_par_feuille: dict, ordre_sommaire: list,
             annees_couvertes: str, publier: bool = True) -> None:
    OUTDIR.mkdir(parents=True, exist_ok=True)
    wb = Workbook()
    wb.remove(wb.active)

    sections: dict[str, list] = {}
    for section, nom, titre, desc, n_lignes in ordre_sommaire:
        sections.setdefault(section, []).append((nom, titre, desc, n_lignes))
    ecrire_sommaire(wb, sections, annees_couvertes)  # SOMMAIRE créé en premier

    for nom, (titre, desc, blocs) in blocs_par_feuille.items():
        ecrire_feuille_groupe(wb, nom, titre, desc, blocs)

    ecrire_metadonnees(wb, annees_couvertes)

    wb.save(FICHIER_XLSX)
    print(f"  ✓ Excel local : {FICHIER_XLSX}")

    if publier:
        s3.upload_file(
            str(FICHIER_XLSX), BUCKET_STAGING, OUTPUT_KEY,
            ExtraArgs={"ContentType": "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet"},
        )
        print(f"  ✓ Uploadé : s3://{BUCKET_STAGING}/{OUTPUT_KEY}")

# ============================================================
# MAIN
# ============================================================

def main() -> None:
    ap = argparse.ArgumentParser(description="Salaire désagrégé par années d'expérience.")
    ap.add_argument("--force", action="store_true", help="Reconstruire le cache local")
    ap.add_argument("--garder-parquet", action="store_true",
                    help="Ne pas supprimer le panel trajectoire nettoyé téléchargé")
    ap.add_argument("--sans-upload", action="store_true",
                    help="Créer seulement la copie Excel locale, sans remplacer la sortie MinIO")
    ap.add_argument("--ps-notebook", action="store_true",
                    help="Prise de service de la paie la plus récente et ancienneté arrondie à 2 décimales "
                         "(méthode du notebook Traiment_Data_Solde_1) ; cache et sorties suffixés "
                         f"« {SUFFIXE_PS_NOTEBOOK} »")
    args = ap.parse_args()

    global CACHE, FICHIER_XLSX, OUTPUT_KEY, PS_NOTEBOOK
    if args.ps_notebook:
        PS_NOTEBOOK = True
        CACHE = CACHE.with_name(CACHE.stem + SUFFIXE_PS_NOTEBOOK + CACHE.suffix)
        FICHIER_XLSX = FICHIER_XLSX.with_name(FICHIER_XLSX.stem + SUFFIXE_PS_NOTEBOOK + FICHIER_XLSX.suffix)
        OUTPUT_KEY = OUTPUT_KEY.replace(".xlsx", f"{SUFFIXE_PS_NOTEBOOK}.xlsx")

    print("=" * 70)
    print(" ÉTAPE 11 — SALAIRE PAR ANNÉES D'EXPÉRIENCE (classes de 5 ans)")
    print(f" Source expérience : s3://{BUCKET_GOLD}/{KEY_PANEL}")
    print(f" Source conformité : s3://{BUCKET_GOLD}/{KEY_STATUTS}")
    print(f" Sortie : {FICHIER_XLSX if args.sans_upload else f's3://{BUCKET_STAGING}/{OUTPUT_KEY}'}")
    print("=" * 70)

    # Les sorties amont sont lues telles quelles : aucune étape 06/07/07a/10 relancée.
    sources = [KEY_PANEL, KEY_STATUTS]
    dates_sources = [s3.head_object(Bucket=BUCKET_GOLD, Key=key)["LastModified"].timestamp()
                     for key in sources]
    if (CACHE.exists() and not args.force
            and {"_organisme", "trimestre"} <= set(pl.scan_parquet(str(CACHE)).collect_schema().names())
            and CACHE.stat().st_mtime >= max(dates_sources)):
        print(f"  ↺ Cache local réutilisé : {CACHE}  (--force pour reconstruire)")
    else:
        chemins = []
        try:
            chemins.append(telecharger_source(KEY_PANEL, "panel_trajectoire_clean_11.parquet"))
            chemins.append(telecharger_source(KEY_STATUTS, "base_avec_statut_corrigee_11.parquet"))
            # Années = celles de la sortie 07a à partir de ANNEE_DEBUT
            ANNEES[:] = sorted(a for a in pl.scan_parquet(str(chemins[1]))
                               .select(pl.col("annee").drop_nulls().unique())
                               .collect().get_column("annee").to_list()
                               if a >= ANNEE_DEBUT)
            if not ANNEES:
                raise ValueError(f"Aucune année dans {KEY_STATUTS} — relancer 07 et 07a")
            print(f"  Années retenues (sortie 07a) : {ANNEES}")
            statistiques_qualite(chemins[0])
            ps_recente = None
            if PS_NOTEBOOK:
                bruts = [telecharger_source(KEY_PANEL_ANNEE.format(annee=a), f"panel_{a}_11.parquet")
                         for a in ANNEES]
                chemins.extend(bruts)
                ps_recente = prise_service_recente(bruts)
            construire_cache(chemins[0], chemins[1], ps_recente)
        finally:
            if not args.garder_parquet:
                for chemin in chemins:
                    if chemin.exists():
                        chemin.unlink()

    lf = pl.scan_parquet(str(CACHE))
    annees_couvertes = (lf.select(pl.col("annee").unique().sort())
                       .collect().get_column("annee").to_list())
    print(f"  Années communes aux deux sources : {annees_couvertes}")
    libelle_annees = ", ".join(map(str, annees_couvertes))

    blocs_par_feuille: dict[str, tuple] = {}
    ordre_sommaire: list[tuple] = []
    largeur = CLASSES_LARGEUR[0]

    for nom_feuille, groupe, desc, section in GROUPES:
        blocs = []
        for metrique in METRIQUES:
            df = tableau_stats(lf, largeur, metrique, groupe)
            blocs.append((LIB_METRIQUE[metrique], df))
        blocs_par_feuille[nom_feuille] = (nom_feuille, desc, blocs)
        ordre_sommaire.append((section, nom_feuille, nom_feuille, desc, len(blocs[0][1])))
        print(f"  · {nom_feuille} : {len(blocs[0][1])} lignes (M1)")

    for annees in (10, 15):
        nom_feuille = f"Experience{annees}Ans"
        desc = f"Agents ayant {annees} années d'expérience révolues [{annees}, {annees + 1}["
        blocs = []
        # Tableaux par trimestre après les tableaux annuels M1 puis M2 : produire_bulletin.py
        # lit les deux premiers tableaux « Année » de la feuille comme M1 et M2 annuels.
        for metrique in METRIQUES:
            for libelle, groupe in (("Ensemble", []),
                                    ("Par année (moyenne de tous les mois de paie de l'année)", ["annee"])):
                df = tableau_annee_exacte(lf, metrique, annees, groupe)
                blocs.append((f"{LIB_METRIQUE[metrique]} — {libelle}", df))
        for metrique in METRIQUES:
            df = tableau_annee_exacte(lf, metrique, annees, ["annee", "trimestre"])
            blocs.append((f"{LIB_METRIQUE[metrique]} — Par trimestre (moyenne des 3 mois de paie du trimestre)", df))
        blocs_par_feuille[nom_feuille] = (f"Expérience : {annees} ans révolus", desc, blocs)
        ordre_sommaire.append(("Expérience ciblée", nom_feuille, f"{annees} ans révolus", desc,
                               len(blocs[0][1])))
        print(f"  · {nom_feuille} : {blocs[0][1]['n_obs'][0]:,} observations (M1)")

    exporter(blocs_par_feuille, ordre_sommaire, libelle_annees,
             publier=not args.sans_upload)

    print("\n" + "=" * 70)
    print(" APERÇU — Global · M1 sans allocation familiale")
    print("=" * 70)
    with pl.Config(tbl_rows=15, tbl_cols=12, fmt_str_lengths=22):
        print(blocs_par_feuille["Global"][2][0][1])

    print("\n" + "=" * 70)
    print(f" ✅ TERMINÉ — {len(GROUPES)} ventilations, 2 cohortes × 2 métriques")
    print(f"    {FICHIER_XLSX if args.sans_upload else f's3://{BUCKET_STAGING}/{OUTPUT_KEY}'}")
    print("=" * 70 + "\n")


if __name__ == "__main__":
    main()
