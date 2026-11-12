# ============================================================
# PANEL ADMIN — ÉTAPE 12 : RECONSTITUTION DU SALAIRE DE GRILLE
# ============================================================
# Reconstitue la méthode de la note de validation du ministère
# (bulletin ANStat T1 2026) : au lieu du salaire réellement payé, chaque
# agent reçoit le salaire théorique de sa position dans la grille.
#
#   salaire de grille = Salaire de Base + Résidence + Logement  (grille)
#                     + Transport réellement payé (code 228)
#
#   - Position dans la grille : barème × grade × classe-échelon, lue dans
#     anstat_2025.txt.xlsx (base = indice × 233,456 ; résidence = 15 %).
#   - Transport : montant payé s'il vaut 10 000, 15 000 ou 20 000 FCFA ;
#     sinon le montant habituel de l'agent sur la période, à défaut 15 000.
#   - Population : tous les agents de la sortie 07a, hors barèmes GREFFE,
#     MAGISTRAT, CORPS DIPL et CORPS PREF, SANS le filtre « Conforme au
#     barème ».
#   - Deux groupes sont ajoutés au champ strict pour approcher les effectifs
#     et la moyenne d'ensemble de la note (champ « élargi ») :
#       1. les agents de la sortie 07a sans position dans la grille de leur
#          barème (surtout des secrétaires de direction C2), valorisés avec
#          la grille du Barême Général pour le même grade et échelon ;
#       2. les enseignants-chercheurs (emplois du barème ENS SUP) présents
#          dans la paie mais absents de la sortie 07a, où leur grade « NF »
#          les fait retirer par le filtre des grades valides.
#     Le classeur donne les indicateurs sur le champ élargi et sur le
#     champ strict.
#   - Ancienneté : années révolues au mois anniversaire
#       (année − année de prise de service) − 1 si le mois de paie précède
#       le mois de prise de service.
#
# Le classeur produit met ces indicateurs à côté de ceux du pipeline
# (script 11 : salaire payé M1, agents conformes, ancienneté mesurée au
# 1er du mois), pour l'ensemble et pour les anciennetés ciblées.
#
# Sources :
#   s3://gold/panel_admin/base_avec_statut_corrigee.parquet      (population, barème, M1)
#   s3://gold/panel_admin/trajectoire-pro/panel_trajectoire_clean.parquet (prise de service corrigée)
#   s3://bronze/panel_admin/MMAAAA.parquet                       (classe-échelon, code 228, emploi, grade)
#   s3://staging/panel_admin/references/anstat_2025.txt.xlsx     (grille)
#   s3://staging/panel_admin/references/FICHIER_ANSTAT_CODE_2025.xlsx (codes classe-échelon)
#   s3://staging/panel_admin/references/CORRESPONDANCE_GRILLE_EMPLOI.xlsx (emploi → barème)
# Sortie  : s3://staging/panel_admin/exports_gold/reconstitution_salaire_grille_AAAA_MM-MM.xlsx
#
# Traitement complémentaire, lancé séparément (hors orchestrateur),
# après 06 → 10 → 07 → 07a.
#
# Usage (depuis src/pipeline) :
#   python 12_reconstitution_salaire_grille.py                       # T1 2026
#   python 12_reconstitution_salaire_grille.py --annee 2026 --mois 4 5 6
#   python 12_reconstitution_salaire_grille.py --sans-upload         # vérification locale
#
# Dépendances :
#   pip install polars fastexcel boto3 python-dotenv openpyxl
# ============================================================

import argparse
import io
import os
import tempfile
import unicodedata
from pathlib import Path

import polars as pl
from openpyxl import Workbook
from openpyxl.styles import Alignment, Font, PatternFill
from openpyxl.utils import get_column_letter

from common.logging_config import setup_pipeline_logging
from common.s3_client import create_s3_client, load_pipeline_env

load_pipeline_env()
logger, _ = setup_pipeline_logging("12_reconstitution_salaire_grille")

# ============================================================
# CONFIGURATION
# ============================================================

BUCKET_GOLD    = os.getenv("BUCKET_GOLD", "gold")
BUCKET_BRONZE  = os.getenv("BUCKET_BRONZE", "bronze")
BUCKET_STAGING = os.getenv("BUCKET_STAGING", "staging")

KEY_STATUTS      = "panel_admin/base_avec_statut_corrigee.parquet"
KEY_TRAJECTOIRE  = "panel_admin/trajectoire-pro/panel_trajectoire_clean.parquet"
KEY_GRILLE       = "panel_admin/references/anstat_2025.txt.xlsx"
KEY_CODES        = "panel_admin/references/FICHIER_ANSTAT_CODE_2025.xlsx"
KEY_CORRESPONDANCE = "panel_admin/references/CORRESPONDANCE_GRILLE_EMPLOI.xlsx"
PREFIX_BRONZE    = "panel_admin"
PREFIX_EXPORTS   = "panel_admin/exports_gold"

FEUILLE_GRILLE = "SALAIRE BRUT"
FEUILLE_CODES  = "GRADE"
COL_ECHELON_GRILLE = "ECHELON/CLASSE"

BAREMES_EXCLUS      = ("GREFFE", "MAGISTRAT", "CORPS DIPL", "CORPS PREF")
TRANSPORTS_NORMAUX  = (10_000.0, 15_000.0, 20_000.0)
TRANSPORT_DEFAUT    = 15_000.0
CODE_TRANSPORT      = "228_F2"
STATUT_CONFORME     = "Conforme au barème"
BAREME_REPLI        = "BAREME GENERAL"   # grille de repli des agents sans position dans leur barème
BAREME_UNIVERSITAIRE = "ENS SUP"         # enseignants-chercheurs absents de la sortie 07a

ORIGINE_07A        = "Sortie 07a, grille du barème"
ORIGINE_REPLI      = "Sortie 07a, grille du Barême Général (repli)"
ORIGINE_UNIVERSITE = "Enseignant-chercheur hors sortie 07a"
DAYS_PER_YEAR       = 365.25

OUTDIR = Path("reconstitution_grille_out")   # copie locale (inspection)

s3 = create_s3_client()

# ============================================================
# OUTILS
# ============================================================

def normaliser(texte: str | None) -> str | None:
    """Majuscules, sans accents, espaces réduits : clé de rapprochement des libellés."""
    if texte is None:
        return None
    t = unicodedata.normalize("NFKD", str(texte))
    t = "".join(c for c in t if not unicodedata.combining(c))
    return " ".join(t.upper().split())


def expr_normalisee(col: str) -> pl.Expr:
    return pl.col(col).cast(pl.Utf8).map_elements(normaliser, return_dtype=pl.Utf8)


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


def telecharger(bucket: str, key: str) -> Path:
    """Télécharge un objet S3 dans le dossier temporaire et renvoie son chemin."""
    tmp = Path(tempfile.gettempdir()) / f"etape12_{bucket}_{Path(key).name}"
    taille = s3.head_object(Bucket=bucket, Key=key)["ContentLength"]
    logger.info(f"  Téléchargement de s3://{bucket}/{key}  ({taille / 1024**2:.1f} MB)")
    s3.download_file(bucket, key, str(tmp))
    return tmp

# ============================================================
# CHARGEMENT DES RÉFÉRENTIELS
# ============================================================

def charger_grille() -> pl.DataFrame:
    """Grille indiciaire : une ligne par barème × grade × classe-échelon."""
    chemin = telecharger(BUCKET_STAGING, KEY_GRILLE)
    try:
        # Classe-échelon lue en texte : la colonne mêle des codes numériques (41, 42…)
        # et alphanumériques (T1, TA…) que l'inférence de type viderait.
        brut = pl.read_excel(chemin, sheet_name=FEUILLE_GRILLE,
                             schema_overrides={COL_ECHELON_GRILLE: pl.Utf8})
    finally:
        chemin.unlink(missing_ok=True)

    cols = {normaliser(c): c for c in brut.columns}
    requis = {
        "secteur": "SECTEUR", "grade": "GRADE", "indice": "INDICE",
        "echelon": normaliser(COL_ECHELON_GRILLE), "base": "SALAIRE DE BASE",
        "residence": "RESIDENCE", "logement": "LOGEMENT", "transport": "TRANSPORT",
    }
    manquantes = [v for v in requis.values() if v not in cols]
    if manquantes:
        raise ValueError(f"Colonnes absentes de {KEY_GRILLE} : {manquantes}")

    grille = brut.select([
        expr_normalisee(cols[requis["secteur"]]).alias("bareme_cle"),
        pl.col(cols[requis["grade"]]).cast(pl.Utf8).str.strip_chars().alias("grade_cle"),
        pl.col(cols[requis["echelon"]]).cast(pl.Utf8).str.strip_chars().alias("code_echelon"),
        pl.col(cols[requis["indice"]]).cast(pl.Int64).alias("indice"),
        pl.col(cols[requis["base"]]).cast(pl.Float64).alias("grille_base"),
        pl.col(cols[requis["residence"]]).cast(pl.Float64).alias("grille_residence"),
        pl.col(cols[requis["logement"]]).cast(pl.Float64).alias("grille_logement"),
    ])
    cles = ["bareme_cle", "grade_cle", "code_echelon"]
    doublons = grille.filter(grille.select(cles).is_duplicated()).height
    if doublons:
        raise ValueError(f"{KEY_GRILLE} : {doublons} lignes en double sur barème × grade × classe-échelon")
    logger.info(f"  ✓ Grille : {grille.height} positions, {grille['bareme_cle'].n_unique()} barèmes")
    return grille


def charger_codes_echelon(codes_grille: list[str]) -> pl.DataFrame:
    """Table libellé de classe-échelon → code, limitée aux codes présents dans la grille."""
    chemin = telecharger(BUCKET_STAGING, KEY_CODES)
    try:
        brut = pl.read_excel(chemin, sheet_name=FEUILLE_CODES)
    finally:
        chemin.unlink(missing_ok=True)

    col_code, col_lib = brut.columns[0], brut.columns[1]
    codes = (
        brut.select([
            pl.col(col_code).cast(pl.Utf8).str.strip_chars().alias("code_echelon"),
            expr_normalisee(col_lib).alias("echelon_cle"),
        ])
        .filter(pl.col("code_echelon").is_in(codes_grille) & pl.col("echelon_cle").is_not_null())
        .unique(subset="echelon_cle", keep="first", maintain_order=True)
    )
    logger.info(f"  ✓ Codes classe-échelon : {codes.height} libellés rapprochés de la grille")
    return codes

def charger_emplois_universitaires() -> list[str]:
    """Emplois (libellés normalisés) rattachés au barème ENS SUP dans la correspondance."""
    chemin = telecharger(BUCKET_STAGING, KEY_CORRESPONDANCE)
    try:
        brut = pl.read_excel(chemin)
    finally:
        chemin.unlink(missing_ok=True)

    cols = {normaliser(c): c for c in brut.columns}
    col_emploi = cols.get("EMPLOI")
    col_bareme = next((c for k, c in cols.items() if k.startswith("BAREME")), None)
    if col_emploi is None or col_bareme is None:
        raise ValueError(f"Colonnes EMPLOI et BAREME attendues dans {KEY_CORRESPONDANCE} : {brut.columns}")
    emplois = (
        brut.select([
            expr_normalisee(col_emploi).alias("emploi_cle"),
            expr_normalisee(col_bareme).alias("bareme_cle"),
        ])
        .filter(pl.col("emploi_cle").is_not_null())
        .unique(subset="emploi_cle", keep="first", maintain_order=True)
        .filter(pl.col("bareme_cle") == BAREME_UNIVERSITAIRE)
        .get_column("emploi_cle").to_list()
    )
    logger.info(f"  ✓ Correspondance : {len(emplois)} emplois du barème {BAREME_UNIVERSITAIRE}")
    return emplois

# ============================================================
# CHARGEMENT DES DONNÉES AGENT-MOIS
# ============================================================

def charger_statuts(annee: int, mois: list[int]) -> pl.DataFrame:
    chemin = telecharger(BUCKET_GOLD, KEY_STATUTS)
    try:
        lf = pl.scan_parquet(str(chemin))
        noms = lf.collect_schema().names()
        requis = {"cle_unique", "matricule", "mois_annee", "annee", "mois", "bareme",
                  "GRADE", "Statut", "montant_brut_sans_ind_sans_alloc"}
        manquantes = requis - set(noms)
        if manquantes:
            raise ValueError(f"Colonnes absentes de {KEY_STATUTS} : {sorted(manquantes)}. "
                             "Relancer les étapes 06, 07 et 07a.")
        statuts = (
            lf.filter((pl.col("annee") == annee) & pl.col("mois").is_in(mois))
            .select([
                pl.col("cle_unique").cast(pl.Utf8),
                pl.col("matricule").cast(pl.Utf8),
                pl.col("mois_annee").cast(pl.Utf8),
                pl.col("mois").cast(pl.Int32),
                pl.col("bareme").cast(pl.Utf8),
                pl.col("GRADE").cast(pl.Utf8).str.strip_chars().alias("grade_cle"),
                pl.col("Statut").cast(pl.Utf8),
                pl.col("montant_brut_sans_ind_sans_alloc").cast(pl.Float64).alias("m1_paye"),
            ])
            .collect()
        )
    finally:
        chemin.unlink(missing_ok=True)

    if statuts.is_empty():
        raise ValueError(f"Aucune observation dans {KEY_STATUTS} pour {annee}, mois {mois}")
    doublons = statuts.filter(statuts.select(["matricule", "mois"]).is_duplicated()).height
    if doublons:
        raise ValueError(f"{KEY_STATUTS} contient {doublons:,} clés agent-mois dupliquées")
    statuts = statuts.with_columns(expr_normalisee("bareme").alias("bareme_cle"))
    logger.info(f"  ✓ Statuts : {statuts.height:,} agents-mois")
    return statuts


def charger_prise_service(annee: int, mois: list[int]) -> pl.DataFrame:
    chemin = telecharger(BUCKET_GOLD, KEY_TRAJECTOIRE)
    try:
        ps = (
            pl.scan_parquet(str(chemin))
            .filter((pl.col("annee") == annee) & pl.col("mois").is_in(mois))
            .select([
                pl.col("matricule").cast(pl.Utf8),
                pl.col("mois").cast(pl.Int32),
                parse_date_multi("prise_service").alias("prise_service"),
            ])
            .unique(subset=["matricule", "mois"], keep="first")
            .collect()
        )
    finally:
        chemin.unlink(missing_ok=True)
    logger.info(f"  ✓ Prise de service : {ps.height:,} agents-mois")
    return ps


def charger_bronze(annee: int, mois: list[int]) -> pl.DataFrame:
    """Classe-échelon et transport payé (code 228), absents de la sortie Gold ;
    matricule, emploi et grade pour retrouver les enseignants-chercheurs."""
    morceaux = []
    for m in mois:
        key = f"{PREFIX_BRONZE}/{m:02d}{annee}.parquet"
        buf = io.BytesIO()
        s3.download_fileobj(BUCKET_BRONZE, key, buf)
        buf.seek(0)
        df = pl.read_parquet(buf, columns=["CLE_UNIQUE", "MATRICULE", "EMPLOI", "GRADE_2",
                                           "CLASSE_ECHELON", CODE_TRANSPORT])
        n_avant = df.height
        df = df.unique(subset="CLE_UNIQUE", keep="first", maintain_order=True)
        if df.height < n_avant:
            logger.warning(f"  ⚠️  s3://{BUCKET_BRONZE}/{key} : {n_avant - df.height:,} "
                           "CLE_UNIQUE en double (première ligne conservée)")
        morceaux.append(df.select([
            pl.col("CLE_UNIQUE").cast(pl.Utf8).alias("cle_unique"),
            pl.col("MATRICULE").cast(pl.Utf8).alias("matricule"),
            pl.lit(m, dtype=pl.Int32).alias("mois"),
            expr_normalisee("EMPLOI").alias("emploi_cle"),
            pl.col("GRADE_2").cast(pl.Utf8).str.strip_chars().alias("grade_bronze"),
            expr_normalisee("CLASSE_ECHELON").alias("echelon_cle"),
            pl.col(CODE_TRANSPORT).cast(pl.Float64, strict=False).round(0).alias("transport_paye"),
        ]))
        logger.info(f"  ✓ Bronze {m:02d}/{annee} : {df.height:,} lignes")
    return pl.concat(morceaux)

# ============================================================
# RECONSTITUTION
# ============================================================

def construire_base(annee: int, mois: list[int]) -> pl.DataFrame:
    grille  = charger_grille()
    codes   = charger_codes_echelon(grille["code_echelon"].unique().to_list())
    statuts = charger_statuts(annee, mois)
    ps      = charger_prise_service(annee, mois)
    bronze  = charger_bronze(annee, mois)
    emplois_univ = charger_emplois_universitaires()

    agents_07a = (
        statuts.drop("mois_annee")
        .join(bronze.select(["cle_unique", "mois", "echelon_cle", "transport_paye"]),
              on=["cle_unique", "mois"], how="left")
        .with_columns(pl.lit(True).alias("sortie_07a"))
    )
    # Enseignants-chercheurs présents dans la paie mais absents de la sortie 07a
    universitaires = (
        bronze
        .join(statuts.select(["cle_unique", "mois"]), on=["cle_unique", "mois"], how="anti")
        .filter(pl.col("emploi_cle").is_in(emplois_univ))
        .select([
            "cle_unique", "matricule", "mois",
            pl.lit(BAREME_UNIVERSITAIRE).alias("bareme"),
            pl.col("grade_bronze").alias("grade_cle"),
            pl.lit(None, dtype=pl.Utf8).alias("Statut"),
            pl.lit(None, dtype=pl.Float64).alias("m1_paye"),
            pl.lit(BAREME_UNIVERSITAIRE).alias("bareme_cle"),
            "echelon_cle", "transport_paye",
            pl.lit(False).alias("sortie_07a"),
        ])
    )
    logger.info(f"  ✓ Enseignants-chercheurs hors sortie 07a : {universitaires.height:,} agents-mois")

    repli = grille.filter(pl.col("bareme_cle") == BAREME_REPLI).select([
        "grade_cle", "code_echelon",
        pl.col("grille_base").alias("repli_base"),
        pl.col("grille_residence").alias("repli_residence"),
        pl.col("grille_logement").alias("repli_logement"),
    ])
    base = (
        pl.concat([agents_07a, universitaires.select(agents_07a.columns)])
        .join(ps, on=["matricule", "mois"], how="left")
        .join(codes, on="echelon_cle", how="left")
        .join(grille, on=["bareme_cle", "grade_cle", "code_echelon"], how="left")
        .join(repli, on=["grade_cle", "code_echelon"], how="left")
    )
    # Origine du salaire de grille, puis repli sur le Barême Général à défaut de position
    base = base.with_columns(
        pl.when(~pl.col("sortie_07a") & pl.col("grille_base").is_not_null()).then(pl.lit(ORIGINE_UNIVERSITE))
        .when(pl.col("sortie_07a") & pl.col("grille_base").is_not_null()).then(pl.lit(ORIGINE_07A))
        .when(pl.col("sortie_07a") & pl.col("repli_base").is_not_null()).then(pl.lit(ORIGINE_REPLI))
        .alias("origine")
    ).with_columns([
        pl.when(pl.col("origine") == ORIGINE_REPLI).then(pl.col(f"repli_{c}"))
        .when(pl.col("origine").is_not_null()).then(pl.col(f"grille_{c}"))
        .alias(f"grille_{c}")
        for c in ("base", "residence", "logement")
    ]).drop(["repli_base", "repli_residence", "repli_logement"])

    # Transport : montant payé s'il est normal, sinon montant habituel de l'agent, sinon défaut
    transport_normal = (
        pl.when(pl.col("transport_paye").is_in(TRANSPORTS_NORMAUX))
        .then(pl.col("transport_paye"))
    )
    base = (
        base
        .with_columns(transport_normal.alias("_tr"))
        .with_columns(pl.col("_tr").drop_nulls().mode().first().over("cle_unique").alias("_tr_habituel"))
        .with_columns(
            pl.coalesce(["_tr", "_tr_habituel", pl.lit(TRANSPORT_DEFAUT)]).alias("transport_retenu")
        )
    )

    periode = pl.date(pl.lit(annee), pl.col("mois"), 1)
    base = base.with_columns([
        (pl.col("grille_base").round(0) + pl.col("grille_residence").round(0)
         + pl.col("grille_logement") + pl.col("transport_retenu")).alias("salaire_grille"),
        # Ancienneté au mois anniversaire (méthode de la note)
        ((pl.lit(annee) - pl.col("prise_service").dt.year())
         - (pl.col("mois") < pl.col("prise_service").dt.month()).cast(pl.Int32))
        .alias("anciennete_anniversaire"),
        # Ancienneté mesurée au 1er du mois (script 11)
        ((periode - pl.col("prise_service")).dt.total_days() / DAYS_PER_YEAR)
        .floor().cast(pl.Int32).alias("anciennete_1er_du_mois"),
        pl.col("bareme_cle").is_in(BAREMES_EXCLUS).fill_null(False).alias("bareme_exclu"),
    ]).drop(["_tr", "_tr_habituel"])

    n_sans_bronze = base.filter(pl.col("echelon_cle").is_null() & pl.col("transport_paye").is_null()).height
    if n_sans_bronze:
        logger.warning(f"  ⚠️  {n_sans_bronze:,} agents-mois sans correspondance dans bronze")
    return base

# ============================================================
# INDICATEURS
# ============================================================

def indicateurs(df: pl.DataFrame, col_salaire: str, col_anc: str, methode: str,
                mois: list[int], anciennetes: list[int]) -> pl.DataFrame:
    """Effectif, moyenne et médiane par périmètre (ensemble, anciennetés) et par mois + période."""
    lignes = []
    perimetres = [("Ensemble", df)] + [
        (f"{a} ans d'ancienneté", df.filter(pl.col(col_anc) == a)) for a in anciennetes
    ]
    for perimetre, sous in perimetres:
        decoupes = [(f"{m:02d}", sous.filter(pl.col("mois") == m)) for m in mois]
        decoupes.append(("Période", sous))
        for libelle, d in decoupes:
            lignes.append({
                "methode": methode, "perimetre": perimetre, "periode": libelle,
                "effectif": d.height,
                "salaire_moyen": round(d[col_salaire].mean()) if d.height else None,
                "salaire_median": round(d[col_salaire].median()) if d.height else None,
            })
    return pl.DataFrame(lignes, schema={
        "methode": pl.Utf8, "perimetre": pl.Utf8, "periode": pl.Utf8,
        "effectif": pl.Int64, "salaire_moyen": pl.Int64, "salaire_median": pl.Int64,
    })


def flux(df: pl.DataFrame, col_salaire: str, mois: list[int]) -> pl.DataFrame:
    """Entrées, sorties et changements de salaire entre mois consécutifs."""
    lignes = []
    for avant, apres in zip(mois[:-1], mois[1:]):
        a = df.filter(pl.col("mois") == avant).select(["cle_unique", pl.col(col_salaire).alias("s_avant")])
        b = df.filter(pl.col("mois") == apres).select(["cle_unique", pl.col(col_salaire).alias("s_apres")])
        entrants = b.join(a, on="cle_unique", how="anti")
        sortants = a.join(b, on="cle_unique", how="anti")
        communs  = a.join(b, on="cle_unique", how="inner").with_columns(
            (pl.col("s_apres") - pl.col("s_avant")).alias("ecart"))
        changes  = communs.filter(pl.col("ecart") != 0)
        lignes.append({
            "de_mois": f"{avant:02d}", "a_mois": f"{apres:02d}",
            "entrees": entrants.height,
            "salaire_moyen_entrants": round(entrants["s_apres"].mean()) if entrants.height else None,
            "sorties": sortants.height,
            "agents_salaire_change": changes.height,
            "ecart_moyen": round(changes["ecart"].mean()) if changes.height else None,
        })
    return pl.DataFrame(lignes, schema={
        "de_mois": pl.Utf8, "a_mois": pl.Utf8, "entrees": pl.Int64,
        "salaire_moyen_entrants": pl.Int64, "sorties": pl.Int64,
        "agents_salaire_change": pl.Int64, "ecart_moyen": pl.Int64,
    })

# ============================================================
# CLASSEUR EXCEL
# ============================================================

ENTETE_FILL = PatternFill("solid", fgColor="1F4E78")
ENTETE_FONT = Font(bold=True, color="FFFFFF")


def ecrire_feuille(wb: Workbook, titre: str, df: pl.DataFrame) -> None:
    ws = wb.create_sheet(titre)
    ws.append(df.columns)
    for cell in ws[1]:
        cell.fill, cell.font = ENTETE_FILL, ENTETE_FONT
        cell.alignment = Alignment(horizontal="center", vertical="center", wrap_text=True)
    for ligne in df.iter_rows():
        ws.append(list(ligne))
    for i, nom in enumerate(df.columns, start=1):
        largeur = max([len(str(nom))] + [len(str(v)) for v in df[nom].head(200).to_list() if v is not None])
        ws.column_dimensions[get_column_letter(i)].width = min(max(12, largeur + 2), 70)
        if df[nom].dtype.is_numeric():
            for cell in ws[get_column_letter(i)][1:]:
                cell.number_format = "#,##0"
    ws.freeze_panes = "A2"


def ecrire_classeur(chemin: Path, feuilles: dict[str, pl.DataFrame]) -> None:
    wb = Workbook()
    wb.remove(wb.active)
    for titre, df in feuilles.items():
        ecrire_feuille(wb, titre, df)
    chemin.parent.mkdir(parents=True, exist_ok=True)
    wb.save(chemin)

# ============================================================
# PROGRAMME PRINCIPAL
# ============================================================

def main() -> None:
    parser = argparse.ArgumentParser(description="Reconstitution du salaire de grille (méthode du ministère)")
    parser.add_argument("--annee", type=int, default=2026)
    parser.add_argument("--mois", type=int, nargs="+", default=[1, 2, 3],
                        help="mois de paie de la période (défaut : 1 2 3)")
    parser.add_argument("--anciennetes", type=int, nargs="+", default=[10, 15],
                        help="anciennetés révolues ciblées (défaut : 10 15)")
    parser.add_argument("--sans-upload", action="store_true",
                        help="écrit le classeur en local uniquement")
    args = parser.parse_args()
    mois = sorted(set(args.mois))
    if not all(1 <= m <= 12 for m in mois):
        parser.error("--mois : valeurs attendues entre 1 et 12")

    logger.info("=" * 70)
    logger.info(f"ÉTAPE 12 — Reconstitution du salaire de grille : {args.annee}, mois {mois}")
    logger.info("=" * 70)

    logger.info("1. Chargement des sources...")
    base = construire_base(args.annee, mois)

    logger.info("2. Populations...")
    champ = base.filter(~pl.col("bareme_exclu") & pl.col("sortie_07a"))
    grille_ok = base.filter(~pl.col("bareme_exclu") & pl.col("salaire_grille").is_not_null())
    grille_stricte = grille_ok.filter(pl.col("origine") == ORIGINE_07A)
    sans_grille = base.filter(~pl.col("bareme_exclu") & pl.col("salaire_grille").is_null())
    pipeline = champ.filter(
        (pl.col("Statut") == STATUT_CONFORME)
        & pl.col("m1_paye").is_not_null() & (pl.col("m1_paye") > 0)
    )
    taux = grille_stricte.height / champ.height if champ.height else 0.0
    logger.info(f"  Sortie 07a hors barèmes exclus        : {champ.height:,}")
    logger.info(f"  Champ strict (grille du barème)       : {grille_stricte.height:,} ({taux:.2%})")
    logger.info(f"  Champ élargi (avec les deux groupes)  : {grille_ok.height:,}")
    logger.info(f"  Sans position de grille (écartés)     : {sans_grille.height:,}")
    logger.info(f"  Population du pipeline (conformes M1) : {pipeline.height:,}")
    if grille_ok.is_empty():
        raise ValueError("Aucun agent rapproché de la grille : vérifier les libellés de barème, grade et classe-échelon")

    logger.info("3. Indicateurs...")
    lib_grille   = "Salaire de grille, champ élargi (méthode du ministère)"
    lib_stricte  = "Salaire de grille, champ strict (sortie 07a, grille du barème)"
    lib_pipeline = "Salaire payé M1, conformes (pipeline, script 11)"
    ind = pl.concat([
        indicateurs(grille_ok, "salaire_grille", "anciennete_anniversaire", lib_grille, mois, args.anciennetes),
        indicateurs(grille_stricte, "salaire_grille", "anciennete_anniversaire", lib_stricte, mois, args.anciennetes),
        indicateurs(pipeline, "m1_paye", "anciennete_1er_du_mois", lib_pipeline, mois, args.anciennetes),
    ])
    comparaison = (
        ind.filter(pl.col("methode") == lib_grille).drop("methode")
        .join(ind.filter(pl.col("methode") == lib_pipeline).drop("methode"),
              on=["perimetre", "periode"], how="left", suffix="_pipeline", maintain_order="left")
        .rename({"effectif": "effectif_grille", "salaire_moyen": "salaire_moyen_grille",
                 "salaire_median": "salaire_median_grille"})
        .with_columns([
            (pl.col("salaire_moyen_grille") - pl.col("salaire_moyen_pipeline")).alias("ecart_moyenne"),
            (pl.col("salaire_median_grille") - pl.col("salaire_median_pipeline")).alias("ecart_mediane"),
        ])
    )
    flux_grille = flux(grille_ok, "salaire_grille", mois)
    composition = (
        grille_ok.group_by(["origine", "mois"])
        .agg([pl.len().alias("effectif"),
              pl.col("salaire_grille").mean().round(0).cast(pl.Int64).alias("salaire_moyen"),
              pl.col("salaire_grille").median().round(0).cast(pl.Int64).alias("salaire_median")])
        .sort(["origine", "mois"])
    )
    non_apparies = (
        sans_grille.group_by(["bareme", "grade_cle", "echelon_cle"])
        .agg(pl.len().alias("agents_mois"))
        .sort("agents_mois", descending=True)
        .rename({"grade_cle": "grade", "echelon_cle": "classe_echelon"})
    )
    metadonnees = pl.DataFrame({
        "element": [
            "Période", "Salaire de grille", "Transport", "Champ strict", "Champ élargi",
            "Ancienneté (grille)", "Population (pipeline)", "Ancienneté (pipeline)",
            "Agents-mois de la sortie 07a hors barèmes exclus", "Agents-mois du champ strict",
            "Agents-mois du champ élargi", "Agents-mois sans position de grille", "Sources",
        ],
        "valeur": [
            f"{args.annee}, mois {', '.join(f'{m:02d}' for m in mois)}",
            "Salaire de Base + Résidence + Logement de la grille anstat_2025 "
            "(barème × grade × classe-échelon) + transport payé",
            "Code 228 payé s'il vaut 10 000, 15 000 ou 20 000 ; sinon montant habituel "
            "de l'agent sur la période ; à défaut 15 000",
            f"Sortie 07a hors barèmes {', '.join(BAREMES_EXCLUS)}, sans filtre « {STATUT_CONFORME} », "
            "agents ayant une position dans la grille de leur barème",
            "Champ strict + agents de la sortie 07a sans position dans leur barème, valorisés avec "
            "la grille du Barême Général (même grade et échelon) + enseignants-chercheurs (emplois "
            f"du barème {BAREME_UNIVERSITAIRE}) présents dans la paie mais absents de la sortie 07a",
            "Années révolues au mois anniversaire de la prise de service corrigée",
            f"Statut = « {STATUT_CONFORME} », M1 > 0, mêmes barèmes exclus",
            "floor((1er du mois − prise de service) / 365,25), comme le script 11",
            f"{champ.height:,}", f"{grille_stricte.height:,} ({taux:.2%})",
            f"{grille_ok.height:,}", f"{sans_grille.height:,}",
            f"s3://{BUCKET_GOLD}/{KEY_STATUTS} ; s3://{BUCKET_GOLD}/{KEY_TRAJECTOIRE} ; "
            f"s3://{BUCKET_BRONZE}/{PREFIX_BRONZE}/MMAAAA.parquet ; "
            f"s3://{BUCKET_STAGING}/{KEY_GRILLE} ; s3://{BUCKET_STAGING}/{KEY_CODES} ; "
            f"s3://{BUCKET_STAGING}/{KEY_CORRESPONDANCE}",
        ],
    })

    for ligne in comparaison.iter_rows(named=True):
        logger.info(
            f"  {ligne['perimetre']:<22} {ligne['periode']:<8} "
            f"grille : n={ligne['effectif_grille']:>7,} moy={ligne['salaire_moyen_grille']:>8,} "
            f"méd={ligne['salaire_median_grille']:>8,} | "
            f"pipeline : n={ligne['effectif_pipeline']:>7,} moy={ligne['salaire_moyen_pipeline']:>8,} "
            f"méd={ligne['salaire_median_pipeline']:>8,}"
        )
    for ligne in composition.iter_rows(named=True):
        logger.info(f"  Composition {ligne['mois']:02d} : {ligne['origine']:<46} "
                    f"n={ligne['effectif']:>7,} moy={ligne['salaire_moyen']:>9,}")
    for ligne in flux_grille.iter_rows(named=True):
        logger.info(
            f"  Flux {ligne['de_mois']}→{ligne['a_mois']} : {ligne['entrees']:,} entrées "
            f"(moy. {ligne['salaire_moyen_entrants']:,}), {ligne['sorties']:,} sorties, "
            f"{ligne['agents_salaire_change']:,} changements de salaire (écart moyen {ligne['ecart_moyen']:,})"
        )

    logger.info("4. Écriture du classeur...")
    nom = f"reconstitution_salaire_grille_{args.annee}_{mois[0]:02d}-{mois[-1]:02d}.xlsx"
    chemin = OUTDIR / nom
    ecrire_classeur(chemin, {
        "Comparaison": comparaison,
        "Indicateurs": ind,
        "Composition": composition,
        "Flux_grille": flux_grille,
        "Non_apparies": non_apparies,
        "Metadonnees": metadonnees,
    })
    logger.info(f"  ✓ {chemin}")

    if args.sans_upload:
        logger.info("  Envoi vers MinIO ignoré (--sans-upload)")
    else:
        key = f"{PREFIX_EXPORTS}/{nom}"
        s3.upload_file(str(chemin), BUCKET_STAGING, key)
        logger.info(f"  ✓ s3://{BUCKET_STAGING}/{key}")


if __name__ == "__main__":
    main()
