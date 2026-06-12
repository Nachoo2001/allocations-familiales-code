library(arrow)
library(stringr)
library(dplyr)
library(tidyr)
library(tibble)
library(DBI)
library(data.table)
library(duckdb)
library(fixest)
library(ggplot2)
library(modelsummary)
library(kableExtra)
library(scales)

# ── Paths ─────────────────────────────────────────────────────────────────────
# Script uses relative paths — working directory must be the project root.
# In RStudio: Session → Set Working Directory → To Source File Location
folder <- "\\\\casd.fr\\casdfs\\Projets\\PRESFAM\\Data\\EDP_EDP_2022"

# ── Directories ───────────────────────────────────────────────────────────────
dir.create("cache", showWarnings = FALSE, recursive = TRUE)

# Nettoyage du répertoire temporaire DuckDB — les fichiers résiduels d'anciens
# runs s'accumulent et peuvent remplir le quota max_temp_directory_size.
unlink("duck_tmp", recursive = TRUE)
dir.create("duck_tmp", showWarnings = FALSE, recursive = TRUE)

# ── DuckDB connection ─────────────────────────────────────────────────────────
# Suppression de la DuckDB existante pour repartir d'une base propre et éviter
# les problèmes de taille liés aux anciennes tables toujours présentes sur disque.
unlink("cache/panel_af.duckdb")
unlink("cache/panel_af.duckdb.wal")

con <- dbConnect(duckdb::duckdb(), dbdir = "cache/panel_af.duckdb")

dbExecute(con, paste0("SET threads = ", max(1L, parallel::detectCores(logical = FALSE) - 1L), ";"))
dbExecute(con, "SET memory_limit = '12GB';")
dbExecute(con, "SET temp_directory          = 'duck_tmp';")
dbExecute(con, "SET max_temp_directory_size = '200GiB';")
dbExecute(con, "SET preserve_insertion_order = false;")
dbExecute(con, "SET enable_progress_bar      = true;")


# ============================================================================ #
## Fonctions utilitaires ----
# ============================================================================ #

# Fonctions de diagnostic réutilisées tout au long du script.
# check_dist_cat : distribution d'une variable catégorielle par année.
# check_dist_num : statistiques descriptives (moyenne, percentiles, taux de manquants) par année.

check_dist_cat <- function(con, table, var, year_col = "AN_FISC", exclude_null = TRUE) {
  where_clause <- if (exclude_null) sprintf("WHERE %s IS NOT NULL", var) else ""
  dbGetQuery(con, sprintf("
    SELECT %s, %s,
           COUNT(*) AS n,
           ROUND(100.0 * COUNT(*) / SUM(COUNT(*)) OVER (PARTITION BY %s), 1) AS pct
    FROM %s
    %s
    GROUP BY %s, %s
    ORDER BY %s, %s
  ", year_col, var, year_col, table, where_clause, year_col, var, year_col, var))
}

check_dist_num <- function(con, table, var, year_col = "AN_FISC") {
  dbGetQuery(con, sprintf("
    SELECT %s,
           COUNT(*)                                                       AS n,
           ROUND(100.0 * SUM(CASE WHEN %s IS NULL THEN 1 ELSE 0 END)
                 / COUNT(*), 1)                                           AS pct_null,
           ROUND(AVG(%s), 2)                                              AS mean,
           ROUND(PERCENTILE_CONT(0.10) WITHIN GROUP (ORDER BY %s), 2)    AS p10,
           ROUND(PERCENTILE_CONT(0.50) WITHIN GROUP (ORDER BY %s), 2)    AS p50,
           ROUND(PERCENTILE_CONT(0.90) WITHIN GROUP (ORDER BY %s), 2)    AS p90,
           MIN(%s)                                                        AS min,
           MAX(%s)                                                        AS max
    FROM %s
    GROUP BY %s
    ORDER BY %s
  ", year_col, var, var, var, var, var, var, var, table, year_col, year_col))
}

# ============================================================================ #
## Chargement donnes EDP dans DuckDB ----
# ============================================================================ #

# Lecture des differents fichiers parquet (FISC_REVENU, FISC_INDIVIDU, FISC_REVDET, FISC_LOGEMENT,
# EAR_INDIVIDU, EAR_LOGEMENT, PANACT, PANNOSAL) 

# Fiscal REVENU — colonnes sélectionnées uniquement
dbExecute(con, paste0("
  CREATE OR REPLACE TABLE rev AS
  SELECT
    -- Clés
    ID_FISC_LOG_DIFF,
    ID_FISC_FOY_DIFF,
    CAST(AN_FISC   AS INTEGER) AS AN_FISC,
    CAST(AN_REVENU AS INTEGER) AS AN_REVENU,
    -- Composition du ménage
    NBPAC, NBPERSM, SEXERF, AGERF, NBERAM, INF14M, SUP14M, NBFOYM,
    -- Revenus et éligibilité
    REVDECM, REVDISPM,
    ZTSAM, ZPERM, ZRICM, ZRNCM, ZVAMM, ZVAMMO,
    -- Niveau de vie
    NB_UC, NIVVIEM, CENTILE, I_PAUVRE50M, I_PAUVRE60M,
    -- Prestations
    M_AFM, M_PAJEM, PFAMM,
    -- Type de ménage
    TU10, OCCTYP, TYPMEN9, TYPMENR,
    -- Géographie
    REG, DEP, I_CHAMPM, DEPCOM
  FROM read_parquet('", folder, "\\EDP_BE2022_FISC_REVENU_*.PARQUET',
    union_by_name = true)
  QUALIFY ROW_NUMBER() OVER (PARTITION BY ID_FISC_LOG_DIFF, AN_FISC) = 1
"))

# Data quality check: confirm no duplicate rows per (ID_FISC_LOG_DIFF, AN_FISC)
dbGetQuery(con, "
  SELECT
    COUNT(*)                                          AS n_rows,
    COUNT(DISTINCT ID_FISC_LOG_DIFF || '_' || CAST(AN_FISC AS VARCHAR))
                                                      AS n_keys,
    COUNT(*) - COUNT(DISTINCT ID_FISC_LOG_DIFF || '_' || CAST(AN_FISC AS VARCHAR))
                                                      AS n_key_dups
  FROM rev
")

# Fiscal INDIVIDU — colonnes sélectionnées uniquement
dbExecute(con, paste0("
  CREATE OR REPLACE TABLE ind AS
  SELECT
    ID_DIFF,
    ID_FISC_FOY_DIFF,
    ID_FISC_LOG_DIFF,
    CAST(AN_FISC AS INTEGER) AS AN_FISC,
    ORDREFIP, TYPE_FISC, TYPE_PRES,
    SEXE, JNAIS, MNAIS, ANAIS,
    TYPE_DECL, I_CHARGE, I_FISC_REVENU,
    LIEN_FAMILIAL, CIDECI, ZOXYZD, DACOED, CODNAIS
  FROM read_parquet('", folder, "\\EDP_BE2022_FISC_INDIVIDU_*.PARQUET',
    union_by_name = true)
"))

# Fiscal REVDET — colonnes sélectionnées uniquement
dbExecute(con, paste0("
  CREATE OR REPLACE TABLE revdet AS
  SELECT
    ID_FISC_FOY_DIFF,
    CAST(AN_FISC AS INTEGER) AS AN_FISC,
    ORDREFIP, TYPE_FISC,
    REV_PRINC,
    YSALI, YCHOI, YRSTI,
    YBICI, YBNCI,
    YRAGI, YALRI
  FROM read_parquet('", folder, "\\EDP_BE2022_FISC_REVDET_*.PARQUET',
    union_by_name = true)
"))

# Fiscal LOGEMENT — colonnes sélectionnées uniquement
dbExecute(con, paste0("
  CREATE OR REPLACE TABLE logement AS
  SELECT
    ID_FISC_LOG_DIFF,
    CAST(AN_FISC AS INTEGER) AS AN_FISC,
    SURFTOT, NBPIEC, NBWC, NBDOUC, NBCH,
    EAU, GAZ, CHAUFF, ELEC, ASCENSEUR, EGOUT,
    LGT_SOCIAL, HLMSEM,
    DATEPERS, DATACHEV
  FROM read_parquet('", folder, "\\EDP_BE2022_FISC_LOGEMENT_*.PARQUET',
    union_by_name = true)
"))

# EAR INDIVIDU — colonnes sélectionnées uniquement
dbExecute(con, paste0("
  CREATE OR REPLACE TABLE ear_ind AS
  SELECT
    ID_DIFF, ID_BI_DIFF, ID_FAM_DIFF, ID_LOG_DIFF,
    CAST(ANNEE_COL AS INTEGER) AS ANNEE_COL,
    BI_EDP,
    SEXE, ANAI, MNAI, JNAI,
    DIPL, CS, TYPACT, EMPL, TP, NAF,
    MOCO, MATR, COUPLE, LPRM, LPRF, APAF,
    IRAND, DCRAN,
    IMMI, INAI, PNAI, INAT, ARRIV, ANAR,  -- variables individuelles migration
    IMMIM, INAIM, PNAI_C_C, INATCC, NATE, NATN,
    POIDS_EA_CALE, POIDS_PANEL_5, POIDS_PANEL_10,
    DEPCOM_CODE, REG_CODE
  FROM read_parquet('", folder, "\\EDP_BE2022_EAR*_INDIVIDU.PARQUET',
    union_by_name = true)
"))

# EAR LOGEMENT — colonnes sélectionnées uniquement
dbExecute(con, paste0("
  CREATE OR REPLACE TABLE ear_logement AS
  SELECT
    ID_LOG_DIFF,
    CAST(ANNEE_COL AS INTEGER) AS ANNEE_COL,
    TYPL, HLML, STOC, ACHL, AEMM, CHFL, SANI, VOIT,
    NBPER, SFM, TYPMD, ICM_R,
    TU09, TU99,
    SEXEM, AGERM, DIPLM, TYPACTM, COUPLEM, MATRM, TPM,
    IMMIM, INAIM, INATM, PNAIM, ARRIVM,
    DEPCOM_CODE, REG_CODE, TC, ZUS,
    POIDS_EA
  FROM read_parquet('", folder, "\\EDP_BE2022_EAR*_LOGEMENT.PARQUET',
    union_by_name = true)
"))

# Panel actifs — colonnes sélectionnées uniquement
dbExecute(con, paste0("
  CREATE OR REPLACE TABLE panel_actifs AS
  SELECT
    ID_DIFF,
    CAST(AN AS INTEGER) AS AN,
    CONTRAT_TRAVAIL, CE,
    NBHEUR, DB, NBENT, DP, DPC,
    CS1, A38, NETNET, NETNETR, SB, SBR
  FROM read_parquet('", folder, "\\EDP_BE2022_PANACT.PARQUET')
"))

# Panel non-salariés — colonnes sélectionnées uniquement
dbExecute(con, paste0("
  CREATE OR REPLACE TABLE panel_independant AS
  SELECT
    ID_DIFF,
    CAST(AN AS INTEGER) AS AN,
    S_NBHEUR, S_DP,
    ENTPAN   AS S_ENTPAN,
    DEPT     AS S_DEPT,
    COMT     AS S_COMT,
    NBSA_ENT AS S_NBSA_ENT
  FROM read_parquet('", folder, "\\EDP_BE2022_PANNOSAL.PARQUET')
"))


# Quick checks on imported data ------

dbGetQuery(con, "SELECT COUNT(*) AS n_rows FROM ind")
dbGetQuery(con, "SELECT COUNT(*) AS n_rows FROM rev")
dbGetQuery(con, "SELECT COUNT(*) AS n_rows FROM revdet")
dbGetQuery(con, "SELECT COUNT(*) AS n_rows FROM logement")
dbGetQuery(con, "SELECT COUNT(*) AS n_rows FROM panel_actifs")
dbGetQuery(con, "SELECT COUNT(*) AS n_rows FROM ear_ind")
dbGetQuery(con, "SELECT COUNT(*) AS n_rows FROM ear_logement")


# 2) Checking if there are dups on the keys to safely merge after

# logement
dbGetQuery(con, "
           SELECT AN_FISC, ID_FISC_LOG_DIFF, 
           COUNT(*) AS n
           FROM logement
           GROUP BY 1,2
           HAVING COUNT (*) > 1
           ORDER BY n DESC, AN_FISC
           ")
#Comment -> no dups


# Revenu
dbGetQuery(con, "
           SELECT AN_FISC, ID_FISC_LOG_DIFF, COUNT(*) AS n
           FROM rev
           GROUP BY 1,2
           HAVING COUNT (*) > 1
           ORDER BY n DESC, AN_FISC
           ")
# Comment -> no dups


# Revdet
dbGetQuery(con, "
           SELECT
           AN_FISC, ID_FISC_FOY_DIFF, ORDREFIP, TYPE_FISC,
           COUNT(*) AS n
           FROM revdet
           GROUP BY AN_FISC, ID_FISC_FOY_DIFF, ORDREFIP, TYPE_FISC
           HAVING COUNT(*) > 1
           ORDER BY n DESC, AN_FISC
           ")
# Comment -> no dups


# Individu
dbGetQuery(con, "
           SELECT
           AN_FISC, ID_FISC_FOY_DIFF, ORDREFIP, TYPE_FISC,
           COUNT(*) AS n
           FROM ind
           GROUP BY AN_FISC, ID_FISC_FOY_DIFF, ORDREFIP, TYPE_FISC
           HAVING COUNT(*) > 1
           ORDER BY n DESC, AN_FISC
           ")
# Comment -> no dups




# ============================================================================ #
## Construction du panel ----
# ============================================================================ #

# Construction pas-à-pas de la base (sections 1-11)
# L'objectif est de construire deux bases:
# - panel_hh : une ligne par ménage × année fiscale, avec les caractéristiques du ménage
#   et du logement, le nombre d'enfants à charge, le revenu en t - 2 du menage, etc
# - panel_individual : les individus contenus dans chaque ménage (donc plusieurs lignes menage x annee) 
# de la base panel_hh. une ligne par individu × année fiscale


# ============================================================================ #
### 1) Restriction de l'échantillon — France métropolitaine, hors ménages complexes ----
# ============================================================================ #

# On garde que les menages en France metropolitaine exclusion des ménages complexes (TYPMENR = 6).
# Harmonisation de la variable type de menage (homme/femme seul(e), monoparental, couple, etc) 
# Prends le nom de TYPMEN_clean, à partir de TYPMENR (post-2014) et TYPMEN9 (pré-2014).

dbExecute(con, "
          CREATE OR REPLACE TABLE rev_clean AS
          SELECT *,
          
          -- Variable type de ménage unifiée sur toute la période
          CASE 
          WHEN AN_FISC >= 2014 AND TYPMENR IS NOT NULL THEN TYPMENR
          WHEN AN_FISC < 2014 AND TYPMEN9 IN (41,42,43) THEN '4' -- couple avec enfant/s
          WHEN AN_FISC < 2014 AND TYPMEN9 IN (21,22)    THEN '5' -- monoparentale avec enfant/s
          WHEN AN_FISC < 2014 AND TYPMEN9 = 50          THEN '6' -- ménage complexe
          WHEN AN_FISC < 2014 AND TYPMEN9 = 30          THEN '3' -- couple sans enfants
          WHEN AN_FISC < 2014 AND TYPMEN9 = 11          THEN '1' -- homme seul
          WHEN AN_FISC < 2014 AND TYPMEN9 = 12          THEN '2' -- femme seule
          ELSE NULL
          END AS TYPMEN_clean
          
          FROM rev
          WHERE DEP NOT IN ('971', '972', '973', '974', '976')
          AND (
          (AN_FISC >= 2014 AND TYPMENR != '6')
          OR
          (AN_FISC < 2014 AND TYPMEN9 != 50)
          )
          ")

dbGetQuery(con, "SELECT COUNT(*) AS n FROM rev")
dbGetQuery(con, "SELECT COUNT(*) AS n FROM rev_clean")



# ---------------------------------------------------------------------------- #
#### 1.1) Ménages complexes versus échantillon retenu ----

# Ceci est juste un check pour regarder les caractéristiques des ménages complexes exclus de l'échantillon, 
# par rapport à notre echantillon retenu, pour voir si il existe un potentiel biais 

dbGetQuery(con, "
           WITH complexes AS (
           SELECT
           REVDECM, NBPERSM, NBPAC, AGERF, SEXERF,
           NIVVIEM, I_PAUVRE60M, TU10, NBFOYM, I_PAUVRE50M, INF14M
           FROM rev
           WHERE DEP NOT IN ('971', '972', '973', '974', '976')
           AND (
           (AN_FISC >= 2014 AND TYPMENR = '6')
           OR (AN_FISC < 2014 AND TYPMEN9 = 50)
           )
           
           ),
           
         sample_hh AS (
           SELECT
           REVDECM, NBPERSM, NBPAC, AGERF, SEXERF,
           NIVVIEM, I_PAUVRE60M, TU10, NBFOYM, I_PAUVRE50M, INF14M
           FROM rev_clean
         ),
         
         --Total
         total AS (
         SELECT COUNT(*) AS n_total
         FROM rev
         WHERE DEP NOT IN ('971', '972', '973', '974', '976')
         ),
         
         combined AS (
         SELECT 'Complexes' AS groupe, * FROM complexes
         UNION ALL
         SELECT 'Echantillon' AS groupe, * FROM sample_hh
         )
         
         SELECT
         groupe,
         COUNT(*) AS n,
         
         --Proporsur ensemble ménages France métropolitaine
         ROUND(100.0 * COUNT(*) / MAX(t.n_total), 1) AS pct_total,
         
         --Age moyen référent
         ROUND(AVG(CAST(AGERF AS DOUBLE)), 1) AS age_ref_moyen,
         
         -- % référent femme
         ROuND(100.0 * SUM(CASE WHEN CAST(SEXERF AS VARCHAR) = '2' THEN 1 END)
         / COUNT(*), 1) AS pct_ref_femme,
         
         --Revenu déclaré moyen et médian
         ROUND(AVG(CAST(REVDECM AS DOUBLE)), 2) AS revenu_moyen,
         ROUND(MEDIAN(CAST(REVDECM AS DOUBLE)), 2) AS revenu_median,
         
         --Niveau de vie moyen
         ROUND(AVG(CAST(NIVVIEM AS DOUBLE)), 2) AS nivviem_moyen,
         ROUND(MEDIAN(CAST(NIVVIEM AS DOUBLE)), 2) AS nivviem_median,
         
         --Taille ménage moyenne
         ROUND(AVG(CAST(NBPERSM AS DOUBLE)), 2) AS nbpers_moyen,
         
         --Nombre de foyers fiscaux
         ROUND(AVG(CAST(NBFOYM AS DOUBLE)), 2) AS nbfoy_moyen,

         
         -- Nombre personnes a charge
         ROUND(AVG(CAST(NBPAC AS DOUBLE)), 2) AS nbpac_moyen,
         
         --Nombre moyen enfants moins de 14 ans
         ROUND(AVG(CAST(INF14M AS DOUBLE)), 2) AS nbenfants_moyen,


         --% pauvreté seuil 60%
         ROUND(100.0 * SUM(CASE WHEN CAST(I_PAUVRE60M AS VARCHAR) = '1' THEN 1 END)
         / COUNT(*), 1) AS pct_pauvre60,
         
         
         --% pauvrete seuil 50%
         ROUND(100.0 * SUM(CASE WHEN CAST(I_PAUVRE50M AS VARCHAR) = '1' THEN 1 END)
         / COUNT(*), 1) AS pct_pauvre50,

         
         -- % rural
         ROUND(100.0 * SUM(CASE WHEN CAST(TU10 AS VARCHAR) = '0' THEN 1 END)
         / COUNT(*), 1) AS pct_rural,
         
         ROUND(100.0 * SUM(CASE WHEN CAST(TU10 AS VARCHAR) IN ('7', '8') THEN 1 END)
         / COUNT(*), 1) AS pct_grande_agglo,
         

         -- % Paris
         ROUND(100.0 * SUM(CASE WHEN CAST(TU10 AS VARCHAR) = '8' THEN 1 END)
         / COUNT(*), 1) AS pct_paris
         
         FROM combined
         CROSS JOIN total t
         GROUP BY groupe
         ORDER BY groupe
         ")





# ============================================================================ #
### 2) Panel d'individus ----
# ============================================================================ #

# Construction de panel_individual en appariant FISC_INDIVIDU et FISC_REVDET (revenus individuels).
# On crée la variable age (AN-FISC - 1) - ANAIS).
# et role_fisc (déclarant, conjoint, personne à charge) à partir de FISC_INDIVIDU.
# les variables age et role_fisc nous permettront de compter le nombre d'enfants dans le ménage

dbExecute(con, "
          CREATE OR REPLACE TABLE panel_individual AS 
          
          WITH ranked AS (
          SELECT i.*,
          CASE 
          WHEN i.TYPE_FISC IN ('01', '1') THEN 'declarant'
          WHEN i.TYPE_FISC IN ('02', '2') THEN 'conjoint'
          ELSE 'personne_a_charge'
          END AS role_fisc,
          CASE
          WHEN i.ANAIS IS NOT NULL
          THEN (i.AN_FISC - 1) - i.ANAIS
          ELSE NULL
          END AS age,
          ROW_NUMBER() OVER (
          PARTITION BY i.AN_FISC, i.ID_FISC_FOY_DIFF, i.TYPE_FISC
          ORDER BY i.ORDREFIP DESC
          ) AS rn
          FROM ind i
          
          INNER JOIN rev_clean r
          ON i.ID_FISC_LOG_DIFF = r.ID_FISC_LOG_DIFF
          AND i.AN_FISC = r.AN_FISC
          WHERE
          i.TYPE_PRES != 9
          AND i.TYPE_DECL != 9
          )
          
          SELECT
          r.* EXCLUDE (rn),
          d.* EXCLUDE (AN_FISC, ID_FISC_FOY_DIFF, ORDREFIP, TYPE_FISC)
          FROM ranked r
          LEFT JOIN revdet d
          USING (AN_FISC, ID_FISC_FOY_DIFF, ORDREFIP, TYPE_FISC)
          WHERE r.rn = 1
          ")


# Check 1: Look at age distribution by fiscal role
check_dist_num(con, "panel_individual", "age", year_col = "role_fisc")
# Comment -> looks globally coherent, personnes à charge younger than others






# ============================================================================ #
### 3) Table de correspondance logement EDP ----
# ============================================================================ #

# La cle ID_FISC_LOG_DIFF identifie un logement fiscal à un moment donné, pas un ménage
# dans le temps. Quand un individu EDP déménage, son ID_FISC_LOG_DIFF change.
# Un panel construit directement sur ID_FISC_LOG_DIFF perdrait donc les ménages mobiles de manière longitudinale.
# (le ménage ne se perdrait pas, mais il apparait sous une nouvelle clé ID_FISC_LOG_DIFF)
# Donc on utilise l'identifiant EDP individuel (ID_DIFF) — stable dans le temps — comme ancre longitudinale, et on enregistre
# pour chaque ID_DIFF × année le(s) ID_FISC_LOG_DIFF du logement courant.
# Un individu peut apparaître dans jusqu'à 2 logements par an (résidence principale
# + secondaire), d'où les suffixes _1 (principal, TYPE_PRES = 1) et _2 (secondaire).
# C'est cette table qui permet de apparier les données fiscales (revenu du menage, etc) à l'individu EDP
# même quand il a déménagé.
# Ceci aussi permet de recuperer le revenu du menage en t - 2 meme dans le cas d'un demenagement

dbExecute(con, "
          CREATE OR REPLACE TABLE edp_logement_map AS
          
          WITH ranked AS (
          SELECT
          ID_DIFF,
          AN_FISC,
          ID_FISC_LOG_DIFF,
          ID_FISC_FOY_DIFF,
          ORDREFIP,
          TYPE_PRES,
          ROW_NUMBER() OVER (
          PARTITION BY ID_DIFF, AN_FISC
          ORDER BY TYPE_PRES ASC, ORDREFIP DESC
          ) AS rn
          FROM panel_individual
          WHERE
          ID_DIFF IS NOT NULL
          AND TYPE_PRES IN (1,2)
          )
          
          SELECT
          ID_DIFF,
          AN_FISC,
          
          -- Logement principal (TYPE_PRES = 1)
          MAX(CASE WHEN rn = 1 THEN ID_FISC_LOG_DIFF END) AS ID_FISC_LOG_DIFF,
          MAX(CASE WHEN rn = 1 THEN ID_FISC_FOY_DIFF END) AS ID_FISC_FOY_DIFF,
          MAX(CASE WHEN rn = 1 THEN TYPE_PRES END) AS TYPE_PRES,
          
          
          MAX(CASE WHEN rn = 2 THEN ID_FISC_LOG_DIFF END) AS ID_FISC_LOG_DIFF_2,
          MAX(CASE WHEN rn = 2 THEN ID_FISC_FOY_DIFF END) AS ID_FISC_FOY_DIFF_2,
          MAX(CASE WHEN rn = 2 THEN TYPE_PRES END) AS TYPE_PRES_2
          
          FROM ranked
          WHERE rn <= 2
          GROUP BY ID_DIFF, AN_FISC
          ")


# Check 1: EDP distribution of logements
dbGetQuery(con, "
           WITH base AS (
           SELECT
           AN_FISC,
           CASE
           WHEN ID_FISC_LOG_DIFF_2 IS NULL THEN '1 logement'
           ELSE '2 logements'
           END AS n_logements,
           COUNT(*) AS n_edp
           FROM edp_logement_map
           GROUP BY AN_FISC, CASE WHEN ID_FISC_LOG_DIFF_2 IS NULL THEN '1 logement' ELSE '2 logements' END
           )
           
           SELECT
           AN_FISC,
           n_logements,
           n_edp,
           ROUND(100.0 * n_edp / SUM(n_edp) OVER (PARTITION BY AN_FISC), 1) AS pct
           FROM base
           ORDER BY AN_FISC, n_logements
           ")


dbGetQuery(con,"
           SELECT
           n_years,
           COUNT(*) AS n_edp,
           ROUND(100.0 * COUNT(*) / SUM(COUNT(*)) OVER (), 1) AS pct
           FROM (
           SELECT
           ID_DIFF,
           COUNT(*) AS n_years
           FROM edp_logement_map
           GROUP BY ID_DIFF
           )
           GROUP BY n_years
           ORDER BY n_years
           ")





# ============================================================================ #
### 4) Panel logement ----
# ============================================================================ #

# Assemblage du panel ménages (panel_hh) par jointure de rev_clean, logement
# et des comptages d'enfants. Chaque ligne = un ménage × une année fiscale.



# ---------------------------------------------------------------------------- #
#### 4.1) Comptage des enfants au niveau du logement ----

# Agrégation du nombre d'enfants au niveau du logement.
# On compte les enfants au sens de la CAF: personne à charge de moins de 20 ans

dbExecute(con, "
          CREATE OR REPLACE TABLE hh_children_log AS
          
          SELECT
          ID_FISC_LOG_DIFF,
          AN_FISC,
          COUNT(*) AS n_children
          FROM panel_individual
          WHERE
          role_fisc = 'personne_a_charge'
          AND age BETWEEN 0 AND 19
          GROUP BY ID_FISC_LOG_DIFF, AN_FISC
          ")



# ---------------------------------------------------------------------------- #
#### 4.2) Âge du plus jeune enfant dans le ménage ----

# Calcul de l'âge du plus jeune enfant déclaré à charge, par logement et par année.
# Cette table est pour ensuite regarder des hétérogeneités

dbExecute(con, "
          CREATE OR REPLACE TABLE hh_youngest_child AS
          
          SELECT
          ID_FISC_LOG_DIFF,
          AN_FISC,
          MIN(age) AS age_youngest,
          MAX(age) AS age_oldest,
          
          --Flag age du plus jeune
          CASE
          WHEN MIN(age) BETWEEN 0 AND 2 THEN 1 -- O-2 ans : crèche / PAJE
          WHEN MIN(age) BETWEEN 3 AND 9 THEN 2 -- 3-9 ans : primaire
          WHEN MIN(age) BETWEEN 10 AND 19 THEN 3 -- 10+ ans 
          ELSE NULL
          END AS youngest_child
          
          FROM panel_individual
          WHERE role_fisc = 'personne_a_charge'
          AND age BETWEEN 0 AND 19
          GROUP BY ID_FISC_LOG_DIFF, AN_FISC
          ")


# Check 1: Disitribution age du plus jeune
dbGetQuery(con, "
           SELECT
           youngest_child,
           COUNT(*) AS n,
           ROUND(100.0 * COUNT(*) / SUM(COUNT(*)) OVER (), 1) AS pct,
           ROUND(AVG(age_youngest), 1) AS age_youngest_mean,
           MIN(age_youngest) AS age_youngest_min,
           MAX(age_youngest) AS age_youngest_max
           FROM hh_youngest_child
           WHERE youngest_child IS NOT NULL
           GROUP BY youngest_child
           ORDER BY youngest_child
           ")


# Check 2: Stabilité temporelle : enfants grandiseent donc youngest child : 0 - 2 devrait baisser
dbGetQuery(con, "
           SELECT
           AN_FISC,
           ROUND(100.0 * SUM(CASE WHEN youngest_child = 1 THEN 1 END)
           / NULLIF(SUM(CASE WHEN youngest_child IS NOT NULL THEN 1 END), 0), 1) AS pct_0_2,
           ROUND(100.0 * SUM(CASE WHEN youngest_child = 2 THEN 1 END)
           / NULLIF(SUM(CASE WHEN youngest_child IS NOT NULL THEN 1 END), 0), 1) AS pct_3_9,
           ROUND(100.0 * SUM(CASE WHEN youngest_child = 3 THEN 1 END)
           / NULLIF(SUM(CASE WHEN youngest_child IS NOT NULL THEN 1 END), 0), 1) AS pct_10_plus
           FROM hh_youngest_child
           GROUP BY AN_FISC
           ORDER BY AN_FISC
           ")





# ---------------------------------------------------------------------------- #
#### 4.3) Jointure des tables revenus et logement ----

# On crée finalement le panel_hh 
# On prend "la spine" de la jointure qui est notre edp_logement_map
# Et pour chaque ID_FISC_LOG_DIFF x AN_FISC on joint les caractéristiques du logement, le revenu et le nombre d'enfants

# For the main logement
dbExecute(con, "
          CREATE OR REPLACE TABLE panel_hh AS 
          SELECT
          e.*,
          
          -- Infos logement 1
          r1.* EXCLUDE (ID_FISC_LOG_DIFF, AN_FISC),
          l1.* EXCLUDE (ID_FISC_LOG_DIFF, AN_FISC),
          COALESCE(c1.n_children, 0) AS n_children,
          
          FROM edp_logement_map e
          
          LEFT JOIN rev_clean r1
          ON e.ID_FISC_LOG_DIFF = r1.ID_FISC_LOG_DIFF
          AND e.AN_FISC = r1.AN_FISC
          LEFT JOIN logement l1
          ON e.ID_FISC_LOG_DIFF = l1.ID_FISC_LOG_DIFF
          AND e.AN_FISC = l1.AN_FISC
          LEFT JOIN hh_children_log c1
          ON e.ID_FISC_LOG_DIFF = c1.ID_FISC_LOG_DIFF
          AND e.AN_FISC = c1.AN_FISC
          ")



# For the second logement when it exists
rev_cols <- dbGetQuery(con, "
                       SELECT column_name
                       FROM information_schema.columns
                       WHERE table_name = 'rev_clean'
                       AND column_name NOT IN ('ID_FISC_LOG_DIFF', 'AN_FISC')
                       ") %>% pull(column_name)


logement_cols <- dbGetQuery(con, "
                       SELECT column_name
                       FROM information_schema.columns
                       WHERE table_name = 'logement'
                       AND column_name NOT IN ('ID_FISC_LOG_DIFF', 'AN_FISC')
                       ") %>% pull(column_name)


rev_select <- paste0("r2.", rev_cols, " AS ", rev_cols, "_2", collapse = ",\n    ")
logement_select <- paste0("l2.", logement_cols, " AS ", logement_cols, "_2", collapse = ",\n    ")


dbExecute(con, glue::glue("
          CREATE OR REPLACE TABLE panel_hh_tmp AS 
          SELECT
          p.*,
          {rev_select},
          {logement_select},
          COALESCE(c2.n_children, 0) AS n_children_2,
          
          FROM panel_hh p
          
          LEFT JOIN rev_clean r2
          ON p.ID_FISC_LOG_DIFF_2 = r2.ID_FISC_LOG_DIFF
          AND p.AN_FISC = r2.AN_FISC
          LEFT JOIN logement l2
          ON p.ID_FISC_LOG_DIFF_2 = l2.ID_FISC_LOG_DIFF
          AND p.AN_FISC = l2.AN_FISC
          LEFT JOIN hh_children_log c2
          ON p.ID_FISC_LOG_DIFF_2 = c2.ID_FISC_LOG_DIFF
          AND p.AN_FISC = c2.AN_FISC
          "))

dbExecute(con, "DROP TABLE panel_hh")
dbExecute(con, "ALTER TABLE panel_hh_tmp RENAME TO panel_hh")



# ---------------------------------------------------------------------------- #
#### 4.4) Revenu du ménage en t-2 ----

# Calcul de REVDECM_t2 : revenu déclaré deux ans avant l'année courante.
# Utilisé comme critère de ressources par la CAF pour détérminer le montant de AF.

dbExecute(con, "
          CREATE OR REPLACE TABLE panel_hh_tmp AS
          
          SELECT
          p.*,
          r_t2.REVDECM AS REVDECM_t2,
          loc_t2.ID_FISC_LOG_DIFF AS ID_FISC_LOG_DIFF_t2

          FROM panel_hh p

          -- Logement de l'individu EDP en t - 2
          LEFT JOIN edp_logement_map loc_t2
          ON p.ID_DIFF = loc_t2.ID_DIFF
          AND p.AN_FISC - 2 = loc_t2.AN_FISC

          -- Revenu de ce logement à t - 2
          LEFT JOIN rev_clean r_t2
          ON loc_t2.ID_FISC_LOG_DIFF = r_t2.ID_FISC_LOG_DIFF
          AND loc_t2.AN_FISC = r_t2.AN_FISC
          ")

dbExecute(con, "DROP TABLE panel_hh")
dbExecute(con, "ALTER TABLE panel_hh_tmp RENAME TO panel_hh")



# Check 1 : Alignment of t - 2 revenu in t
dbGetQuery(con, "
           SELECT
           p.ID_FISC_LOG_DIFF,
           p.AN_FISC,
           p.REVDECM AS revenu_2015,
           p.REVDECM_t2,
           r.AN_REVENU AS rev_income_year,
           r.REVDECM AS revenu_2013
           FROM panel_hh p
           LEFT JOIN rev_clean r
           ON p.ID_FISC_LOG_DIFF = r.ID_FISC_LOG_DIFF
           AND r.AN_REVENU = 2013
           WHERE p.AN_REVENU = 2015
           LIMIT 50
           ")




# ---------------------------------------------------------------------------- #
#### 4.5) Détection des transitions de composition du ménage ----

# Identification des ménages dont le nombre d'enfants ou le statut matrimonial
# change entre deux années consécutives (separation, demenagement, union, etc).
# dummy moved -> déménagement (ID_FISC_LOG_DIFF en t - 1 != ID_FISC_LOG_DIFF en t)

dbExecute(con, "
          CREATE OR REPLACE TABLE panel_hh_tmp AS
          
          SELECT
          p.*,
          
          -- Logement année précédente
          LAG(p.ID_FISC_LOG_DIFF) OVER (
          PARTITION BY p.ID_DIFF
          ORDER BY p.AN_FISC
          ) AS ID_FISC_LOG_DIFF_lag1,
          
          -- Flag déménagement t vs t - 1
          CASE
          WHEN LAG(p.ID_FISC_LOG_DIFF) OVER (
          PARTITION BY p.ID_DIFF ORDER BY p.AN_FISC
          ) IS NULL THEN NULL
          WHEN p.ID_FISC_LOG_DIFF != LAG(p.ID_FISC_LOG_DIFF) OVER (
          PARTITION BY p.ID_DIFF ORDER BY p.AN_FISC
          ) THEN 1
          ELSE 0 
          END AS moved,
          
          -- Type ménage l'année précédante
          LAG(p.TYPMEN_clean) OVER (
          PARTITION BY p.ID_DIFF
          ORDER BY p.AN_FISC
          ) AS TYPMEN_lag1,
          
          -- Flag changement de structure du ménage
          CASE
          WHEN LAG(p.TYPMEN_clean) OVER (
          PARTITION BY p.ID_DIFF ORDER BY p.AN_FISC
          ) IS NULL THEN NULL
          WHEN p.TYPMEN_clean != LAG(p.TYPMEN_clean) OVER (
          PARTITION BY p.ID_DIFF ORDER BY p.AN_FISC
          ) THEN 1 
          ELSE 0
          END AS TYPMEN_change,
          
          -- Séparation : couple (3 ou 4) -> seul ou monoparental (1, 2 ou 5)
          CASE
          WHEN LAG(p.TYPMEN_clean) OVER (
          PARTITION BY p.ID_DIFF ORDER BY p.AN_FISC
          ) IN (3, 4)
          AND p.TYPMEN_clean IN (1, 2, 5) THEN 1
          ELSE 0
          END AS sep_event,
          
          -- Mise en couple : seul ou monopaental (1, 2, 5) -> couple (3 ou 4)
          CASE
          WHEN LAG(p.TYPMEN_clean) OVER (
          PARTITION BY p.ID_DIFF ORDER BY p.AN_FISC
          ) IN (1, 2, 5)
          AND p.TYPMEN_clean IN (3, 4) THEN 1 
          ELSE 0
          END AS union_event,
          
          -- Apparition d'un enfant : sans enfant -> avec enfant (1, 2, 3 -> 4 ou 5)
          CASE
          WHEN LAG(p.TYPMEN_clean) OVER (
          PARTITION BY p.ID_DIFF ORDER BY p.AN_FISC
          ) IN (1, 2, 3)
          AND p.TYPMEN_clean IN (4, 5) THEN 1 
          ELSE 0
          END AS first_child,
          
          -- Dernier enfant parti: avec enfant -> sans enfant (4,5 -> 1, 2, 3)
          CASE
          WHEN LAG(p.TYPMEN_clean) OVER (
          PARTITION BY p.ID_DIFF ORDER BY p.AN_FISC
          ) IN (4,5)
          AND p.TYPMEN_clean IN (1, 2, 3) THEN 1
          ELSE 0
          END AS last_child_left,
          
          -- Flag apparition enfant supplémentaire
          CASE
          WHEN LAG(p.n_children) OVER (
          PARTITION BY p.ID_DIFF ORDER BY p.AN_FISC
          ) IS NULL THEN NULL
          WHEN p.n_children > LAG(p.n_children) OVER (
          PARTITION BY p.ID_DIFF ORDER BY p.AN_FISC
          ) THEN 1
          ELSE 0
          END AS new_child_event
          
          FROM panel_hh p
          
          ")

dbExecute(con, "DROP TABLE panel_hh")
dbExecute(con, "ALTER TABLE panel_hh_tmp RENAME TO panel_hh")



# Check 1:
dbGetQuery(con, "
           SELECT
           n_years,
           COUNT(*) AS n_edp,
           ROUND(100.0 * COUNT(*) / SUM(COUNT(*)) OVER (), 1) AS pct
           FROM (
           SELECT ID_DIFF, COUNT(*) AS n_years
           FROM panel_hh
           GROUP BY ID_DIFF
           )
           GROUP BY n_years
           ORDER BY n_years
           ")



check_dist_cat(con, "panel_hh", "TYPMEN_clean")


dbGetQuery(con, "
           SELECT
           AN_FISC,
           ROUND(100.0 * SUM(moved) / NULLIF(SUM(CASE WHEN moved IS NOT NULL THEN 1 END), 0), 1) AS pct_moved,
           ROUND(100.0 * SUM(sep_event) / NULLIF(SUM(CASE WHEN sep_event IS NOT NULL THEN 1 END), 0), 1) AS pct_sep,
           ROUND(100.0 * SUM(union_event) / NULLIF(SUM(CASE WHEN union_event IS NOT NULL THEN 1 END), 0), 1) AS pct_union,
           ROUND(100.0 * SUM(new_child_event) / NULLIF(SUM(CASE WHEN new_child_event IS NOT NULL THEN 1 END), 0), 1) AS pct_new_child
           FROM panel_hh
           GROUP BY AN_FISC
           ORDER BY AN_FISC
           ")



# Check: Checking moved coherence
dbGetQuery(con, "
           WITH edp_sample AS (
           SELECT ID_DIFF
           FROM edp_logement_map
           GROUP BY ID_DIFF
           HAVING COUNT(*) >= 5
           LIMIT 10
           )
           
           SELECT
           e.ID_DIFF,
           e.AN_FISC,
           e.ID_FISC_LOG_DIFF,
           e.ID_FISC_LOG_DIFF_2,
           e.TYPE_PRES,
           e.TYPE_PRES_2,
           r.TYPMEN_clean,
           r.NBFOYM,
           r.NBPERSM,
           c.n_children AS n_children_log,
           CASE
           WHEN LAG(e.ID_FISC_LOG_DIFF) OVER (
           PARTITION BY e.ID_DIFF ORDER BY e.AN_FISC
           ) IS NULL THEN NULL
           WHEN e.ID_FISC_LOG_DIFF != LAG(e.ID_FISC_LOG_DIFF) OVER (
           PARTITION BY e.ID_DIFF ORDER BY e.AN_FISC
           ) THEN 1
           ELSE 0 
           END AS moved
           
           FROM edp_logement_map e
           INNER JOIN edp_sample s
           ON e.ID_DIFF = s.ID_DIFF
           LEFT JOIN rev_clean r
           ON e.ID_FISC_LOG_DIFF = r.ID_FISC_LOG_DIFF
           AND e.AN_FISC = r.AN_FISC
           LEFT JOIN hh_children_log c
           ON e.ID_FISC_LOG_DIFF = c.ID_FISC_LOG_DIFF
           AND e.AN_FISC = c.AN_FISC
           ORDER BY e.ID_DIFF, e.AN_FISC
           ")


# ---------------------------------------------------------------------------- #
#### 4.4.bis) Enrichissement de panel_hh — catégories d'âge, plus jeune enfant, monoparental ----

# On joint hh_youngest_child pour récupérer youngest_child et on construit
# youngest_child_group (label), age_ref_cat (tranches d'âge du référent),
# et monoparental (dummy TYPMEN_clean = '5').

dbExecute(con, "
          CREATE OR REPLACE TABLE panel_hh_tmp AS
          SELECT
          h.*,
          CASE
          WHEN h.AGERF < 30 THEN 'Moins de 30 ans'
          WHEN h.AGERF >= 30 AND h.AGERF < 40 THEN '30-39 ans'
          WHEN h.AGERF >= 40 AND h.AGERF < 50 THEN '40-49 ans'
          WHEN h.AGERF >= 50 THEN '50 ans ou plus'
          ELSE NULL
          END AS age_ref_cat,
          y.youngest_child,
          CASE
          WHEN y.youngest_child = 1 THEN '0-2 ans'
          WHEN y.youngest_child = 2 THEN '3-9 ans'
          WHEN y.youngest_child = 3 THEN '10+ ans'
          ELSE NULL
          END AS youngest_child_group,
          CASE
          WHEN h.TYPMEN_clean IS NULL THEN NULL
          WHEN h.TYPMEN_clean = '5'   THEN 1
          ELSE 0
          END AS monoparental
          FROM panel_hh h
          LEFT JOIN hh_youngest_child y
          ON h.ID_FISC_LOG_DIFF = y.ID_FISC_LOG_DIFF
          AND h.AN_FISC = y.AN_FISC
          ")


dbExecute(con, "DROP TABLE panel_hh")
dbExecute(con, "ALTER TABLE panel_hh_tmp RENAME TO panel_hh")




# ============================================================================ #
### 5) Enrichissement par les données EAR logements ----
# ============================================================================ #

# Ajout des informations socio-démographiques issues du recensement (EAR) au panel
# ménages via l'identifiant logement EDP. Inclut diplôme, origine migratoire, taille de commune.


# ---------------------------------------------------------------------------- #
#### 5.1) Table de correspondance ID_DIFF → ID_LOG_DIFF ----

# Pour linker les tables fiscales et les tables de recensement, la clé d'appariemment
# (la cle commune aux deux tables) est la cle EDP (ID_DIFF). 

# pont ID_DIFF et ID_LOG_DIFF
# pour chaque individu EDP, on trouve le logement recensé pour chaque année. 
# Si plusieurs bulletins existent, on garde celui avec le poids plus élevé.

dbExecute(con, "
          CREATE OR REPLACE TABLE ear_location AS 
          
          WITH ranked AS (
          SELECT
          ID_DIFF,
          ID_LOG_DIFF,
          ANNEE_COL,
          ROW_NUMBER () OVER (
          PARTITION BY ID_DIFF, ANNEE_COL
          ORDER BY POIDS_EA_CALE DESC
          ) AS rn
          FROM ear_ind
          WHERE
          ID_DIFF IS NOT NULL
          AND ID_LOG_DIFF IS NOT NULL
          AND BI_EDP = '1'
          )
          
          SELECT
          ID_DIFF,
          ID_LOG_DIFF,
          ANNEE_COL
          FROM ranked
          WHERE rn = 1
          ")


# ---------------------------------------------------------------------------- #
#### 5.2) Table EAR logement agrégée ----

# Agrégation des variables EAR au niveau du logement : diplôme du référent,
# origine migratoire, localisation géographique (rural, taille de commune).

-
dbExecute(con, "
          CREATE OR REPLACE TABLE ear_hh AS
          
          SELECT
          el.ID_DIFF,
          el.ANNEE_COL,
          el.ID_LOG_DIFF,
          lg.* EXCLUDE (ID_LOG_DIFF, ANNEE_COL)
          
          FROM ear_location el
          LEFT JOIN ear_logement lg
          ON el.ID_LOG_DIFF = lg.ID_LOG_DIFF
          AND el.ANNEE_COL = lg.ANNEE_COL
          ")


# ---------------------------------------------------------------------------- #
#### 5.3) Jointure sur panel_hh ----

# Jointure de panel_hh avec les variables EAR agrégées au niveau du logement.

#Join les variables EAR logement sur notre panel de ménages panel_hh

dbExecute(con, "
          CREATE OR REPLACE TABLE panel_hh_tmp AS
          
          WITH ear_aligned AS (
          SELECT
          ID_DIFF,
          ANNEE_COL + 1 AS AN_FISC,
          * EXCLUDE (ID_DIFF, ANNEE_COL)
          FROM ear_hh
          )
          
          SELECT
          h.*,
          e.* EXCLUDE (ID_DIFF, AN_FISC)
          FROM panel_hh h
          LEFT JOIN ear_aligned e
          ON h.ID_DIFF = e.ID_DIFF
          AND h.AN_FISC = e.AN_FISC")


dbExecute(con, "DROP TABLE panel_hh")
dbExecute(con, "ALTER TABLE panel_hh_tmp RENAME TO panel_hh")



# ---------------------------------------------------------------------------- #
#### 5.4) Imputation des années manquantes ----

# Propagation (forward/backward fill) des variables EAR pour les années sans observation
# au recensement, afin de avoir plus de couverture (méthode INED)

dbExecute(con, "
          CREATE OR REPLACE TABLE panel_hh_tmp AS
            SELECT
              *,
              
              LAST_VALUE(DIPLM   IGNORE NULLS) OVER w AS DIPLM_filled,
              LAST_VALUE(TYPACTM   IGNORE NULLS) OVER w AS TYPACTM_filled,
              LAST_VALUE(STOC    IGNORE NULLS) OVER w AS STOC_filled,
              LAST_VALUE(IMMIM IGNORE NULLS) OVER w AS IMMIM_filled,
              LAST_VALUE(PNAIM   IGNORE NULLS) OVER w AS PNAIM_filled,
              LAST_VALUE(INATM   IGNORE NULLS) OVER w AS INATM_filled,
              LAST_VALUE(TU99   IGNORE NULLS) OVER w AS TU99filled,
              LAST_VALUE(HLML  IGNORE NULLS) OVER w AS HLML_filled,
          
              LAST_VALUE(
                CASE WHEN ID_LOG_DIFF IS NOT NULL THEN AN_FISC END
                IGNORE NULLS
              ) OVER w AS ear_source_year
          
            FROM panel_hh
          
            WINDOW w AS (
              PARTITION BY ID_DIFF
                ORDER BY AN_FISC
              ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
  )
")

dbExecute(con, "DROP TABLE panel_hh")
dbExecute(con, "ALTER TABLE panel_hh_tmp RENAME TO panel_hh")





# ---------------------------------------------------------------------------- #
#### 5.5) Recodage diplôme et statut migratoire ----

# Création des variables diplome_ref_label, immigre_ref et etranger_ref à partir
# des codes bruts EAR. Construction des catégories de taille de commune (rural).

dbExecute(con, "
  CREATE OR REPLACE TABLE panel_hh_tmp AS

  WITH base AS (
    SELECT
      *,

      -- Diplome recode (referent du menage)
      CASE
        WHEN ear_source_year < 2016 THEN
          CASE
            WHEN TRIM(DIPLM_filled) IN ('01','02','03','11','12','13','14') THEN 1
            WHEN TRIM(DIPLM_filled) IN ('15','16')                         THEN 2
            WHEN TRIM(DIPLM_filled) = '17'                                 THEN 3
            WHEN TRIM(DIPLM_filled) = '18'                                 THEN 4
            ELSE NULL
          END
        WHEN ear_source_year >= 2016 THEN
          CASE
            WHEN TRIM(DIPLM_filled) IN ('01','02','03','11','12','13')     THEN 1
            WHEN TRIM(DIPLM_filled) IN ('14','15')                         THEN 2
            WHEN TRIM(DIPLM_filled) = '16'                                 THEN 3
            WHEN TRIM(DIPLM_filled) IN ('17','18','19')                    THEN 4
            ELSE NULL
          END
        ELSE NULL
      END AS diplome_ref,

      -- Nationalité recodée
      CASE
        WHEN TRIM(INATM_filled) = '11' THEN 1
        WHEN TRIM(INATM_filled) = '12' THEN 2
        WHEN TRIM(INATM_filled) = '21' THEN 3
        ELSE NULL
      END AS nationalite_ref,

      -- Dummy immigre
      CASE
        WHEN TRIM(INATM_filled) = '11'         THEN 0
        WHEN TRIM(INATM_filled) IN ('12','21') THEN 1
        ELSE NULL
      END AS immigre_ref,

      -- Urbain/rural (via TU10 du fiscal)
      CASE
        WHEN TRIM(CAST(TU10 AS VARCHAR)) = '0' THEN 1
        WHEN TRIM(CAST(TU10 AS VARCHAR)) IN ('1','2','3','4','5','6','7','8') THEN 0
        ELSE NULL
      END AS rural,

      CASE
        WHEN TRIM(CAST(TU10 AS VARCHAR)) = '0' THEN 1
        WHEN TRIM(CAST(TU10 AS VARCHAR)) IN ('1','2','3','4','5') THEN 2
        WHEN TRIM(CAST(TU10 AS VARCHAR)) IN ('6','7','8') THEN 3
        ELSE NULL
      END AS taille_commune

    FROM panel_hh
  )

  SELECT
    *,

    -- Labels derives du code numerique
    CASE
      WHEN diplome_ref = 1 THEN 'Inferieur au bac'
      WHEN diplome_ref = 2 THEN 'Bac'
      WHEN diplome_ref = 3 THEN 'Bac+2'
      WHEN diplome_ref = 4 THEN 'Bac+3 ou plus'
      ELSE NULL
    END AS diplome_ref_label,

    CASE
      WHEN nationalite_ref = 1 THEN 'Francais de naissance'
      WHEN nationalite_ref = 2 THEN 'Francais par acquisition'
      WHEN nationalite_ref = 3 THEN 'Etranger'
      ELSE NULL
    END AS nationalite_ref_label,

    CASE
      WHEN rural = 0 THEN 'Urbain'
      WHEN rural = 1 THEN 'Rural'
      ELSE NULL
    END AS rural_label,

    CASE
      WHEN taille_commune = 1 THEN 'Rural'
      WHEN taille_commune = 2 THEN 'Urbain petit/moyen (<100k)'
      WHEN taille_commune = 3 THEN 'Grande ville (>=100k)'
      ELSE NULL
    END AS taille_commune_label

  FROM base
")

dbExecute(con, "DROP TABLE panel_hh")
dbExecute(con, "ALTER TABLE panel_hh_tmp RENAME TO panel_hh")




# Check 1: Couverture
dbGetQuery(con, "
           SELECT
           AN_FISC,
           COUNT(*) AS n_total,
           -- Couverture brute EAR (avant forward-fill)
           SUM(CASE WHEN ID_LOG_DIFF IS NOT NULL THEN 1 END) AS n_avec_ear,
           ROUND(100.0 * SUM(CASE WHEN ID_LOG_DIFF IS NOT NULL THEN 1 END)
           / COUNT(*), 1) AS pct_ear_brut,
           -- Couverture après forward-fill
           SUM(CASE WHEN DIPLM_filled IS NOT NULL THEN 1 END) AS n_diplm_filled,
           ROUND(100.0 * SUM(CASE WHEN DIPLM_filled IS NOT NULL THEN 1 END)
           / COUNT(*), 1) AS pct_diplm_filled,
           SUM(CASE WHEN IMMIM_filled IS NOT NULL THEN 1 END) AS n_immim_filled,
           ROUND(100.0 * SUM(CASE WHEN IMMIM_filled IS NOT NULL THEN 1 END)
           / COUNT(*), 1) AS pct_immim_filled
           FROM panel_hh
           GROUP BY AN_FISC
           ORDER BY AN_FISC
           ")


# Check 2: Distribution rural / urbain
check_dist_cat(con, "panel_hh", "rural")


# Check 3: Distribution taille de la commune
check_dist_cat(con, "panel_hh", "taille_commune")



# Check 4: Distribution nationalite du referant du menage
check_dist_cat(con, "panel_hh", "nationalite_ref")


# Check 5: Distribution immigration referant
check_dist_cat(con, "panel_hh", "immigre_ref")


# Check 6: Distribution niveau de diplome du référent du ménage
check_dist_cat(con, "panel_hh", "diplome_ref_label")






# ============================================================================ #
### 6) Assignation des groupes de traitement ----
# ============================================================================ #

# Seuils d'éligibilité que la CAF utilise pour le montant versé des allocations familiales 
# les seuils sont actualisés tout les ans  (IPCHT) et assignation
# de chaque ménage à l'un des trois groupes : Full allocations, Demi, Quart.


# ---------------------------------------------------------------------------- #
#### 6.1) Taux d'inflation (IPCHT) ----

# Import et rebasage des indices des prix à la consommation (IPCHT) pour calculer
# les seuils AF en euros constants.

dbExecute(con, "
          CREATE OR REPLACE TABLE af_rates AS
          SELECT * FROM(
          VALUES 
          -- Pre reform years: we take same thresholds as 2015
          (2010, 0.0000),
          (2011, 0.0000),
          (2012, 0.0000),
          (2013, 0.0000),
          (2014, 0.0000),
          (2015, 0.0000), 
          
          -- Reform year and post reform years revalorisation rates
          -- seuils sont indexes aux IPC hors tabac. Source: Art.L521-1 CSS, Legifrance
          -- Source: INSEE 'Infromations rapides', janvier de chaque année

          (2016, 0.002), -- IPCHT 2015 -> 2016: +0,2% (IR n9, jan 2017)
          (2017, 0.010), -- IPCHT 2016 -> 2017: +1% (IR n9, jan 2018)
          (2018, 0.016), -- IPCHT 2017 -> 2018: +1,6% (IR n9, jan 2019)
          (2019, 0.009), -- IPCHT 2018 -> 2019: +0,9% (IR n9, jan 2020)
          (2020, 0.002), -- IPCHT 2019 -> 2020: +0,2% (IR n9, jan 2021)
          (2021, 0.016), -- IPCHT 2020 -> 2021: +1,6% (IR n9, jan 2022)
          (2022, 0.053)) -- IPCHT 2021 -> 2022: +5,3% (IR n9, jan 2023)
          AS t(AN_FISC, IPCHT_rate) 
          ")


# ---------------------------------------------------------------------------- #
#### 6.2) Seuils AF ajustés de l'inflation ----

# Calcul de th1 (Full → Half allocations), th2 (Half → Quarter) et extra_child
# par enfant supplémentaire, en euros de l'année de référence.
dbExecute(con, "
          CREATE OR REPLACE TABLE af_th AS
          SELECT
          AN_FISC,
          
          -- on fait un produit cumulatif -> T2018 = T2015 x (1 + r2016) x (1 + r2017) x (1 + r2018)
          -- pas de fonction cumprod en SQL donc on fait une somme en log
          
          CAST(ROUND(67140 * EXP(SUM(LN(1 + IPCHT_rate)) OVER (ORDER BY AN_FISC)), 0) AS INTEGER) AS th1,
          CAST(ROUND(89490 * EXP(SUM(LN(1 + IPCHT_rate)) OVER (ORDER BY AN_FISC)), 0) AS INTEGER) AS th2,
          CAST(ROUND(5595 * EXP(SUM(LN(1 + IPCHT_rate)) OVER (ORDER BY AN_FISC)), 0) AS INTEGER) AS extra_child
          
          FROM af_rates
          ORDER BY AN_FISC
          ")




# ============================================================================ #
### 7) Panel ménages final — échantillon 2 enfants ou plus ----
# ============================================================================ #

# Panel final niveau ménage
# Restriction à l'échantillon traité : ménages avec au moins 2 enfants et revenu observé 
# en t-2 observé. Construction de treat_group (variable) et treat_group_fixed (groupe fixé
# à la première année d'observation).

dbExecute(con, "
          CREATE OR REPLACE TABLE panel_hh_2children AS 
          
          WITH base AS (
          SELECT
          h.*,
          th.th1,
          th.th2,
          th.extra_child,
          
          CASE WHEN h.AN_FISC >= 2016 THEN 1 ELSE 0 END AS post,
          
          -- Treatment groups : basé sur revenu en t - 2
          CASE
          WHEN h.REVDECM_t2 <= (th.th1 + (h.n_children - 2) * th.extra_child)
          THEN 'Full Benefits'
          WHEN h.REVDECM_t2 <= (th.th2 + (h.n_children - 2) * th.extra_child)
          THEN 'Half Benefits'
          ELSE 'Quarter Benefits'
          END AS treat_group
          
          FROM panel_hh h
          LEFT JOIN af_th th
          ON h.AN_FISC = th.AN_FISC
          
          WHERE h.n_children >= 2
          AND h.REVDECM_t2 IS NOT NULL
          
          ),
          
          -- Fixed Treatment : dernière observation pré réforme dispo 
          -- Fallback 2015 -> 2014 -> 2013
          treat_ref AS (
          SELECT
          ID_DIFF,
          treat_group AS treat_group_fixed,
          AN_FISC AS an_fisc_ref
          FROM (
          SELECT *,
          ROW_NUMBER() OVER (
          PARTITION BY ID_DIFF
          ORDER BY AN_FISC DESC
          ) AS rn
          FROM base
          WHERE AN_FISC <= 2015
          )
          WHERE rn = 1
          ),
          
          --Inclure toues observations, meme quand REVDECM_t2 NULL
          --treat_group = NULL su pas de REVDECM_t2 (ce qui est normal)
          -- treat_group_fixed = propagé
          
          all_2children AS (
          SELECT
          h.*,
          th.th1, th.th2, th.extra_child,
          CASE WHEN h.AN_FISC >= 2016 THEN 1 ELSE 0 END AS post,
          
          CASE
          WHEN REVDECM_t2 IS NULL THEN NULL
          WHEN h.REVDECM_t2 <= (th.th1 + (h.n_children - 2) * th.extra_child)
          THEN 'Full Benefits'
          WHEN h.REVDECM_t2 <= (th.th2 + (h.n_children - 2) * th.extra_child)
          THEN 'Half Benefits'
          ELSE 'Quarter Benefits'
          END AS treat_group
          
          FROM panel_hh h
          LEFT JOIN af_th th
          ON h.AN_FISC = th.AN_FISC
          WHERE h.n_children >= 2
          )
          
          --Join treat_group_fixed sur toutes les observations
          SELECT
          * EXCLUDE (rn),
          CASE WHEN treat_group IS NULL THEN NULL
               WHEN treat_group = 'Half Benefits' THEN 1 ELSE 0 END    AS treat_half,
          CASE WHEN treat_group IS NULL THEN NULL
               WHEN treat_group = 'Quarter Benefits' THEN 1 ELSE 0 END AS treat_quarter,
          CASE WHEN treat_group_fixed IS NULL THEN NULL
               WHEN treat_group_fixed = 'Half Benefits' THEN 1 ELSE 0 END    AS treat_half_fixed,
          CASE WHEN treat_group_fixed IS NULL THEN NULL
               WHEN treat_group_fixed = 'Quarter Benefits' THEN 1 ELSE 0 END AS treat_quarter_fixed,
          CASE
            WHEN treat_group_fixed = 'Full Benefits'    THEN th1 - REVDECM_t2
            WHEN treat_group_fixed = 'Quarter Benefits' THEN REVDECM_t2 - th2
            ELSE NULL
          END AS dist_to_threshold
          FROM (
          SELECT
          a.*,
          t.treat_group_fixed,
          t.an_fisc_ref,
          ROW_NUMBER() OVER (
          PARTITION BY a.ID_FISC_LOG_DIFF, a.AN_FISC
          ORDER BY a.ID_DIFF
          ) AS rn
          FROM all_2children a
          LEFT JOIN treat_ref t ON a.ID_DIFF = t.ID_DIFF
          )
          WHERE rn = 1
          ")


# Check 1: Children distribution — 0 and 1 should be gone
check_dist_cat(con, "panel_hh_2children", "n_children")

# Check 2: Treatment distribution x year and x post
check_dist_cat(con, "panel_hh_2children", "treat_group")
check_dist_cat(con, "panel_hh_2children", "treat_group",       year_col = "post")
check_dist_cat(con, "panel_hh_2children", "treat_group_fixed")
check_dist_cat(con, "panel_hh_2children", "treat_group_fixed", year_col = "post")



# ============================================================================ #
### 7.bis) Panel ménages — groupe de comparaison 1 enfant ----
# ============================================================================ #

# Construction du groupe de comparaison : ménages avec exactement 1 enfant.

dbExecute(con, "
  CREATE OR REPLACE TABLE panel_hh_1child AS

  SELECT DISTINCT
    h.ID_FISC_LOG_DIFF,
    h.AN_FISC,
    CASE WHEN h.AN_FISC >= 2016 THEN 1 ELSE 0 END AS post,
    h.REVDECM_t2,
    h.n_children,
    h.TYPMEN_clean,
    h.monoparental,
    h.rural,
    h.taille_commune,
    h.AGERF,
    h.age_ref_cat,
    h.youngest_child,
    h.youngest_child_group,
    th.th1,
    th.th2,
    th.extra_child,

    -- Income group using same absolute thresholds as treated group (placebo: no AF for 1 child)
    CASE
      WHEN h.REVDECM_t2 <= th.th1 THEN '1 child - Full'
      WHEN h.REVDECM_t2 <= th.th2 THEN '1 child - Half'
      ELSE '1 child - Quarter'
    END AS treat_group_1child

  FROM panel_hh h
  LEFT JOIN af_th th ON h.AN_FISC = th.AN_FISC

  WHERE h.n_children = 1
    AND h.REVDECM_t2 IS NOT NULL
")




# ============================================================================ #
### 8) Panel adultes ----
# ============================================================================ #

# Assemblage du panel adultes (panel_adults) à partir de FISC_INDIVIDU, PANACT,
# PANNOSAL et EAR. Unité d'observation : adulte (déclarant ou conjoint) × année.

# L'objectif est de avoir une base avec les parents de notre base de ménages On exclue les personnes à charge

dbExecute(con, "
  CREATE OR REPLACE TABLE panel_adults AS
  SELECT p.*
  FROM panel_individual p
  WHERE p.role_fisc IN ('declarant', 'conjoint')
")


# ---------------------------------------------------------------------------- #
#### 8.1) Ajout des variables PANACT (salariés) et PANNOSAL (indépendants) ----

# On fait un join avec PANACT (salariés) et PANNOSAL (self employed)
# pour enrichir panel_adults des variables d'heures travaillées et de revenus.

# Pre-check: column name collisions between PANACT and PANNOSAL (excluding join keys)
dbGetQuery(con, "
  SELECT a.column_name
  FROM information_schema.columns a
  INNER JOIN information_schema.columns b
    ON a.column_name = b.column_name
  WHERE a.table_name = 'panel_actifs'
    AND b.table_name = 'panel_independant'
    AND a.column_name NOT IN ('ID_DIFF', 'AN')
")
# Should return 0 rows — if not, rename conflicting columns before joining

dbExecute(con, "
  CREATE OR REPLACE TABLE panel_adults_tmp AS
  SELECT
    a.*,
    pa.* EXCLUDE (ID_DIFF, AN),
    pi.* EXCLUDE (ID_DIFF, AN)
  FROM panel_adults a
  LEFT JOIN panel_actifs pa
    ON a.ID_DIFF = pa.ID_DIFF
    AND pa.AN = a.AN_FISC - 1
  LEFT JOIN panel_independant pi
    ON a.ID_DIFF = pi.ID_DIFF
    AND pi.AN = a.AN_FISC - 1
")

dbExecute(con, "DROP TABLE panel_adults")
dbExecute(con, "ALTER TABLE panel_adults_tmp RENAME TO panel_adults")

# Check coverage: pct_null = share not matched (not employed / not self-employed)
check_dist_num(con, "panel_adults", "NBHEUR")      # PANACT: hours worked
check_dist_num(con, "panel_adults", "DP")           # PANACT: working days
check_dist_cat(con, "panel_adults", "CE")           # PANACT: contract type
check_dist_num(con, "panel_adults", "S_NBHEUR")    # PANNOSAL: hours worked
check_dist_num(con, "panel_adults", "S_DP")        # PANNOSAL: working days


# ---------------------------------------------------------------------------- #
#### 8.2) Ajout des variables EAR individu ----

# Jointure avec les données EAR au niveau individuel : diplôme, statut migratoire
# et âge issu du recensement.

dbExecute(con, "
  CREATE OR REPLACE TABLE panel_adults_tmp AS

  WITH
  ear_dedup AS (
    SELECT * EXCLUDE (rn)
    FROM (
      SELECT *,
        ROW_NUMBER() OVER (
          PARTITION BY ID_LOG_DIFF, ANNEE_COL, ANAI, SEXE
          ORDER BY POIDS_EA_CALE DESC
        ) AS rn
      FROM ear_ind
      WHERE ID_LOG_DIFF IS NOT NULL
        AND ANAI IS NOT NULL
        AND SEXE IS NOT NULL
    )
    WHERE rn = 1
  ),

  log_traceur AS (
    SELECT
      p.ID_FISC_LOG_DIFF,
      p.AN_FISC,
      el.ID_LOG_DIFF AS ID_LOG_DIFF_ear,
      ROW_NUMBER() OVER (
        PARTITION BY p.ID_FISC_LOG_DIFF, p.AN_FISC
        ORDER BY p.ID_DIFF
      ) AS rn
    FROM panel_individual p
    INNER JOIN ear_location el
      ON p.ID_DIFF = el.ID_DIFF
      AND p.AN_FISC = el.ANNEE_COL + 1
    WHERE p.ID_DIFF IS NOT NULL
  ),

  log_ear AS (
    SELECT ID_FISC_LOG_DIFF, AN_FISC, ID_LOG_DIFF_ear
    FROM log_traceur
    WHERE rn = 1
  )

  SELECT
    p.*,
    e.SEXE   AS SEXE_ear,
    e.DIPL   AS DIPL_ear,
    e.CS     AS CS_ear,
    e.TYPACT AS TYPACT_ear,
    e.EMPL   AS EMPL_ear,
    e.TP     AS TP_ear,
    e.IMMI   AS IMMI_ear,
    e.INAI   AS INAI_ear,
    e.PNAI   AS PNAI_ear,
    e.INAT   AS INAT_ear,
    e.ARRIV  AS ARRIV_ear,
    e.ANAR   AS ANAR_ear,
    e.MOCO   AS MOCO_ear,
    e.MATR   AS MATR_ear,
    e.COUPLE AS COUPLE_ear,
    CASE WHEN e.ANAI IS NOT NULL THEN 'matched' ELSE NULL END AS ear_match_type

  FROM panel_adults p

  LEFT JOIN log_ear l
    ON p.ID_FISC_LOG_DIFF = l.ID_FISC_LOG_DIFF
    AND p.AN_FISC = l.AN_FISC

  LEFT JOIN ear_dedup e
    ON l.ID_LOG_DIFF_ear = e.ID_LOG_DIFF
    AND p.AN_FISC = e.ANNEE_COL + 1
    AND CAST(p.ANAIS AS INTEGER) = e.ANAI
    AND p.SEXE = e.SEXE
")

dbExecute(con, "DROP TABLE panel_adults")
dbExecute(con, "ALTER TABLE panel_adults_tmp RENAME TO panel_adults")


# ---------------------------------------------------------------------------- #
#### 8.3) Imputation des années manquantes ----

# Propagation des variables EAR pour les individus non observés certaines années.

dbExecute(con, "
  CREATE OR REPLACE TABLE panel_adults_tmp AS

  SELECT
    *,
    LAST_VALUE(SEXE_ear   IGNORE NULLS) OVER w AS SEXE_ear_filled,
    LAST_VALUE(DIPL_ear   IGNORE NULLS) OVER w AS DIPL_ear_filled,
    LAST_VALUE(CS_ear     IGNORE NULLS) OVER w AS CS_ear_filled,
    LAST_VALUE(TYPACT_ear IGNORE NULLS) OVER w AS TYPACT_ear_filled,
    LAST_VALUE(IMMI_ear   IGNORE NULLS) OVER w AS IMMI_ear_filled,
    LAST_VALUE(PNAI_ear   IGNORE NULLS) OVER w AS PNAI_ear_filled,
    LAST_VALUE(INAT_ear   IGNORE NULLS) OVER w AS INAT_ear_filled,
    LAST_VALUE(ARRIV_ear  IGNORE NULLS) OVER w AS ARRIV_ear_filled,
    LAST_VALUE(MOCO_ear   IGNORE NULLS) OVER w AS MOCO_ear_filled,
    LAST_VALUE(MATR_ear   IGNORE NULLS) OVER w AS MATR_ear_filled,
    LAST_VALUE(COUPLE_ear IGNORE NULLS) OVER w AS COUPLE_ear_filled,

    LAST_VALUE(
      CASE WHEN ear_match_type IS NOT NULL THEN AN_FISC END
      IGNORE NULLS
    ) OVER w AS ear_source_year

  FROM panel_adults

  WINDOW w AS (
    PARTITION BY CASE
      WHEN ID_DIFF IS NOT NULL THEN ID_DIFF
      ELSE CAST(ANAIS AS VARCHAR) || '_' || SEXE || '_' || ID_FISC_LOG_DIFF
    END
    ORDER BY AN_FISC
    ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
  )
")

dbExecute(con, "DROP TABLE panel_adults")
dbExecute(con, "ALTER TABLE panel_adults_tmp RENAME TO panel_adults")



# ---------------------------------------------------------------------------- #
#### 8.4) Recodage diplôme et origine migratoire ----

# Construction de diplome_label, immigre et etranger à partir des codes EAR bruts,
# en cohérence avec le recodage effectué au niveau ménage (section 5.5).

dbExecute(con, "
  CREATE OR REPLACE TABLE panel_adults_tmp AS

  WITH base AS (
    SELECT
      *,

      CASE
        WHEN ear_source_year < 2016 THEN
          CASE
            WHEN TRIM(DIPL_ear_filled) IN ('01','02','03','11','12','13','14') THEN 1
            WHEN TRIM(DIPL_ear_filled) IN ('15','16')                         THEN 2
            WHEN TRIM(DIPL_ear_filled) = '17'                                 THEN 3
            WHEN TRIM(DIPL_ear_filled) = '18'                                 THEN 4
            ELSE NULL
          END
        WHEN ear_source_year >= 2016 THEN
          CASE
            WHEN TRIM(DIPL_ear_filled) IN ('01','02','03','11','12','13')     THEN 1
            WHEN TRIM(DIPL_ear_filled) IN ('14','15')                         THEN 2
            WHEN TRIM(DIPL_ear_filled) = '16'                                 THEN 3
            WHEN TRIM(DIPL_ear_filled) IN ('17','18','19')                    THEN 4
            ELSE NULL
          END
        ELSE NULL
      END AS diplome,

      CASE
        WHEN TRIM(INAT_ear_filled) = '11' THEN 1
        WHEN TRIM(INAT_ear_filled) = '12' THEN 2
        WHEN TRIM(INAT_ear_filled) = '21' THEN 3
        ELSE NULL
      END AS nationalite,

      CASE
        WHEN TRIM(INAT_ear_filled) = '11'         THEN 0
        WHEN TRIM(INAT_ear_filled) IN ('12','21') THEN 1
        ELSE NULL
      END AS immigre,

      -- Flag lieu de naissance depuis CODNAIS (fiscal)
      CASE
        WHEN CODNAIS IS NULL OR CODNAIS = '00000' THEN NULL
        WHEN SUBSTR(CODNAIS, 1, 2) = '99'         THEN 1
        WHEN SUBSTR(CODNAIS, 1, 2) IN ('97','98') THEN 2
        ELSE 3
      END AS lieu_naissance

    FROM panel_adults
  )

  SELECT
    *,

    CASE
      WHEN diplome = 1 THEN 'Inferieur au bac'
      WHEN diplome = 2 THEN 'Bac'
      WHEN diplome = 3 THEN 'Bac+2'
      WHEN diplome = 4 THEN 'Bac+3 ou plus'
      ELSE NULL
    END AS diplome_label,

    CASE
      WHEN nationalite = 1 THEN 'Francais de naissance'
      WHEN nationalite = 2 THEN 'Francais par acquisition'
      WHEN nationalite = 3 THEN 'Etranger'
      ELSE NULL
    END AS nationalite_label,

    CASE
      WHEN lieu_naissance = 1 THEN 'Ne a etranger'
      WHEN lieu_naissance = 2 THEN 'Ne DOM/COM'
      WHEN lieu_naissance = 3 THEN 'Ne metropole'
      ELSE NULL
    END AS lieu_naissance_label,

    CASE
      WHEN lieu_naissance = 1       THEN 1
      WHEN lieu_naissance IN (2, 3) THEN 0
      ELSE NULL
    END AS etranger,

    CASE WHEN diplome IS NULL THEN NULL WHEN diplome = 1  THEN 1 ELSE 0 END AS inf_bac,
    CASE WHEN diplome IS NULL THEN NULL WHEN diplome >= 2 THEN 1 ELSE 0 END AS bac_ouplus

  FROM base
")

dbExecute(con, "DROP TABLE panel_adults")
dbExecute(con, "ALTER TABLE panel_adults_tmp RENAME TO panel_adults")


# ---------------------------------------------------------------------------- #
#### 8.5) Construction des variables de résultats du marché du travail ----

# Calcul des outcomes : employed, self_employed, full_time, weekly_hours_52,
# weekly_hours_e (salariés), weekly_hours_se (indépendants), revenu_activite, wage_income.

dbExecute(con, "
  CREATE OR REPLACE TABLE panel_adults_tmp AS

  WITH base AS (
    SELECT
      *,

      -- NBHEUR_clean: treat 0 as missing for employed individuals
      CASE
        WHEN NULLIF(TRIM(REV_PRINC), '.') IN ('1','5','6','7')
          AND NBHEUR IS NOT NULL AND NBHEUR = 0
        THEN NULL
        ELSE NBHEUR
      END AS NBHEUR_clean,

      -- S_NBHEUR_clean: treat 0 as missing for self-employed individuals
      CASE
        WHEN NULLIF(TRIM(REV_PRINC), '.') IN ('5','6','7')
          AND S_NBHEUR IS NOT NULL AND S_NBHEUR = 0
        THEN NULL
        ELSE S_NBHEUR
      END AS S_NBHEUR_clean,

      -- employed: 1 = salary or self-employment as main revenue
      CASE
        WHEN NULLIF(TRIM(REV_PRINC), '.') IS NULL              THEN NULL
        WHEN TRIM(REV_PRINC) IN ('1','5','6','7')              THEN 1
        WHEN TRIM(REV_PRINC) IN ('0','2','3','4')              THEN 0
        ELSE NULL
      END AS employed,

      -- self_employed: NULL when REV_PRINC missing
      CASE
        WHEN NULLIF(TRIM(REV_PRINC), '.') IS NULL THEN NULL
        WHEN TRIM(REV_PRINC) IN ('5','6','7')     THEN 1
        ELSE 0
      END AS self_employed,

      -- selfemp_income: sum of agricultural + BIC + BNC revenues
      CASE
        WHEN YRAGI IS NULL AND YBICI IS NULL AND YBNCI IS NULL THEN NULL
        ELSE COALESCE(TRY_CAST(YRAGI AS DOUBLE), 0)
           + COALESCE(TRY_CAST(YBICI AS DOUBLE), 0)
           + COALESCE(TRY_CAST(YBNCI AS DOUBLE), 0)
      END AS selfemp_income,

      -- full_time: 1 if full-time contract, only defined for employed individuals
      CASE
        WHEN NULLIF(TRIM(REV_PRINC), '.') IN ('1','5','6','7') AND TRIM(CE) = 'C' THEN 1
        WHEN NULLIF(TRIM(REV_PRINC), '.') IN ('1','5','6','7') AND CE IS NOT NULL  THEN 0
        ELSE NULL
      END AS full_time,

      CASE
        WHEN NBENT IS NULL THEN NULL
        WHEN NBENT > 1     THEN 1
        ELSE 0
      END AS more_than_one_job

    FROM panel_adults
  )

  SELECT
    *,

    -- revenu_activite: total earned income (salary + self-employment)
    CASE
      WHEN YSALI IS NULL AND selfemp_income IS NULL THEN NULL
      ELSE COALESCE(TRY_CAST(YSALI AS DOUBLE), 0) + COALESCE(selfemp_income, 0)
    END AS revenu_activite,

    -- weekly_hours_52: unified annual hours (salaried + self-employed) / 52 weeks, capped at 80
    CASE
      WHEN employed != 1 OR employed IS NULL                                                    THEN NULL
      WHEN NBHEUR_clean IS NULL AND S_NBHEUR_clean IS NULL                                     THEN NULL
      WHEN ROUND((COALESCE(NBHEUR_clean, 0) + COALESCE(S_NBHEUR_clean, 0)) / 52.0, 2) > 80   THEN NULL
      ELSE ROUND((COALESCE(NBHEUR_clean, 0) + COALESCE(S_NBHEUR_clean, 0)) / 52.0, 2)
    END AS weekly_hours_52,

    -- weekly_hours_e: NBHEUR_clean / 52 for salaried workers only (employed=1, self_employed=0)
    CASE
      WHEN employed != 1 OR self_employed = 1 OR employed IS NULL THEN NULL
      WHEN NBHEUR_clean IS NULL                                   THEN NULL
      WHEN ROUND(NBHEUR_clean / 52.0, 2) > 80                    THEN NULL
      ELSE ROUND(NBHEUR_clean / 52.0, 2)
    END AS weekly_hours_e,

    -- weekly_hours_se: S_NBHEUR_clean / 52 for self-employed workers only
    CASE
      WHEN self_employed != 1 OR self_employed IS NULL THEN NULL
      WHEN S_NBHEUR_clean IS NULL                      THEN NULL
      WHEN ROUND(S_NBHEUR_clean / 52.0, 2) > 80       THEN NULL
      ELSE ROUND(S_NBHEUR_clean / 52.0, 2)
    END AS weekly_hours_se,

    -- wage_income: YSALI only for salaried workers (REV_PRINC = '1')
    CASE
      WHEN NULLIF(TRIM(REV_PRINC), '.') = '1' THEN TRY_CAST(YSALI AS DOUBLE)
      ELSE NULL
    END AS wage_income,

    -- statut_emploi: employment status label
    CASE
      WHEN employed IS NULL  THEN NULL
      WHEN self_employed = 1 THEN 'Indépendant'
      WHEN employed = 1      THEN 'Salarié'
      ELSE                        'Non employé'
    END AS statut_emploi

  FROM base
")

dbExecute(con, "DROP TABLE panel_adults")
dbExecute(con, "ALTER TABLE panel_adults_tmp RENAME TO panel_adults")



# ============================================================================ #
### 9) Panel adultes final — jointure avec les échantillons traité et de comparaison ----
# ============================================================================ #

# Création de panel_adults_2children (panel_adults × panel_hh_2children) en gardant que les 
# adultes qui sont présents dans les ménages de notre base de ménage (INNER JOIN)

dbExecute(con, "
  CREATE OR REPLACE TABLE panel_adults_2children AS

  SELECT
    a.*,
    h.treat_group,
    h.treat_group_fixed,
    h.treat_half,
    h.treat_quarter,
    h.treat_half_fixed,
    h.treat_quarter_fixed,
    h.post,
    h.REVDECM_t2,
    h.dist_to_threshold,
    h.n_children,
    h.th1,
    h.th2,
    h.TYPMEN_clean,
    h.monoparental,
    h.rural,
    h.taille_commune,
    h.AGERF,
    h.age_ref_cat,
    h.youngest_child,
    h.youngest_child_group,

    CAST(a.AN_FISC - 1 AS INTEGER) AS year,

    CASE
      WHEN h.TYPMEN_clean = '5'                             THEN 'Monoparental'
      WHEN h.TYPMEN_clean = '4' AND a.CIDECI IN ('M', 'O') THEN 'Couple marié/pacsé'
      WHEN h.TYPMEN_clean = '4'                             THEN 'Couple non marié'
      ELSE NULL
    END AS menage_cat

  FROM panel_adults a
  INNER JOIN panel_hh_2children h
    ON a.ID_FISC_LOG_DIFF = h.ID_FISC_LOG_DIFF
    AND a.AN_FISC = h.AN_FISC
")

# Check: attrition from INNER JOIN — adults kept vs total
dbGetQuery(con, "
  SELECT
    (SELECT COUNT(*) FROM panel_adults)           AS n_panel_adults,
    (SELECT COUNT(*) FROM panel_adults_2children) AS n_adults_2children,
    ROUND(100.0 *
      (SELECT COUNT(*) FROM panel_adults_2children) /
      (SELECT COUNT(*) FROM panel_adults), 1)     AS pct_kept
")

# Check: CIDECI values — menage_cat uses IN ('M', 'O') so verify all raw
# values are known; unexpected values land in 'Couple non marié' silently
check_dist_cat(con, "panel_adults_2children", "CIDECI")


# Panel d'adultes appartenant aux ménages avec un seul enfant (groupe de comparaison)
# Même structure que panel_adults_2children pour permettre un UNION ALL direct dans data_for_plot_het

dbExecute(con, "
  CREATE OR REPLACE TABLE panel_adults_1child AS

  SELECT
    a.*,
    h.treat_group_1child AS treat_group,
    h.post,
    h.REVDECM_t2,
    h.n_children,
    h.th1,
    h.th2,
    h.TYPMEN_clean,
    h.monoparental,
    h.rural,
    h.taille_commune,
    h.AGERF,
    h.age_ref_cat,
    h.youngest_child,
    h.youngest_child_group,

    CAST(a.AN_FISC - 1 AS INTEGER) AS year,

    CASE
      WHEN h.TYPMEN_clean = '5'                             THEN 'Monoparental'
      WHEN h.TYPMEN_clean = '4' AND a.CIDECI IN ('M', 'O') THEN 'Couple marié/pacsé'
      WHEN h.TYPMEN_clean = '4'                             THEN 'Couple non marié'
      ELSE NULL
    END AS menage_cat

  FROM panel_adults a
  INNER JOIN panel_hh_1child h
    ON  a.ID_FISC_LOG_DIFF = h.ID_FISC_LOG_DIFF
    AND a.AN_FISC           = h.AN_FISC
")

dbGetQuery(con, "
  SELECT
    (SELECT COUNT(*) FROM panel_adults)        AS n_panel_adults,
    (SELECT COUNT(*) FROM panel_adults_1child) AS n_adults_1child,
    ROUND(100.0 *
      (SELECT COUNT(*) FROM panel_adults_1child) /
      (SELECT COUNT(*) FROM panel_adults), 1)  AS pct_kept
")



# Check 1: Coverage brut vs filled
dbGetQuery(con, "
           SELECT
           AN_FISC,
           COUNT(*) AS n_total,
           --Brut
           SUM(CASE WHEN DIPL_ear IS NOT NULL THEN 1 END) AS n_dipl_brut,
           ROUND(100.0 * SUM(CASE WHEN DIPL_ear IS NOT NULL THEN 1 END)
           / COUNT(*), 1) AS pct_dipl_brut,
           -- Après fill
           SUM(CASE WHEN DIPL_ear_filled IS NOT NULL THEN 1 END) AS n_dipl_filled,
           ROUND(100.0 * SUM(CASE WHEN DIPL_ear_filled IS NOT NULL THEN 1 END)
           / COUNT(*), 1) AS pct_dipl_filled
           FROM panel_adults
           GROUP BY AN_FISC
           ORDER BY AN_FISC
           ")


# Check 2: SEXE Fiscal vs EAR coherence
dbGetQuery(con, "
           SELECT
           AN_FISC,
           COUNT(*) AS n_avec_ear,
           SUM(CASE WHEN CAST(SEXE AS VARCHAR) = CAST(SEXE_ear AS VARCHAR)
           THEN 1 END) AS n_sexe_coherent,
           ROUND(100.0 * SUM(CASE WHEN CAST(SEXE AS VARCHAR) = CAST(SEXE_ear AS VARCHAR)
           THEN 1 END) / COUNT(*), 1) AS pct_sexe_coherent
           FROM panel_adults
           WHERE ear_match_type IS NOT NULL
           AND SEXE_ear IS NOT NULL
           GROUP BY AN_FISC
           ORDER BY AN_FISC
           ")




# ============================================================================ #
### 10) Export Parquet et import en R ----
# ============================================================================ #

# Export de panel_hh_2children et panel_adults_2children en Parquet dans cache/.
# Import en R via arrow pour les analyses nécessitant un traitement hors DuckDB.

#On écrit en parquet les fichiers pour chaque sample
dbExecute(con, "
          COPY panel_hh_2children
          TO 'cache/panel_hh_2children.parquet'
          (FORMAT PARQUET);
          ")


dbExecute(con,"
          COPY panel_adults_2children
          TO 'cache/panel_adults_2children.parquet'
          (FORMAT PARQUET);
          ")


# On importe les samples sur R
hh_ds <- read_parquet("cache/panel_hh_2children.parquet") %>% setDT()
indiv_ds <- read_parquet("cache/panel_adults_2children.parquet") %>% setDT()



# ============================================================================ #
### 11) Quelques graphiques descriptifs ----
# ============================================================================ #

# Visualisations de contrôle : distribution des revenus autour des seuils AF
# et évolution du taux de bénéficiaires dans le temps.

# ---------------------------------------------------------------------------- #
#### 11.1) Densité et CDF des revenus autour des seuils ----

# Voir graphiquement la distribution des ménages dans chaque groupe de traitement pour l'année 2015
# Les dashed lines correspondent aux deux thresholds de la réforme

plot_cdf_income <- function(data, year0, children0, x_max = NULL) {
  
  ds <- data %>%
    filter(AN_REVENU == year0, n_children == children0,
           !is.na(REVDECM_t2),
           REVDECM_t2 >=0,
           REVDECM_t2 <= x_max) %>%
    arrange(REVDECM_t2) %>%
    mutate(cdf = row_number() / n())
  
  th1 <- 67140 + (children0 - 2) * 5595
  th2 <- 89491 + (children0 - 2) * 5595
  
  if(is.null(x_max)) {
    x_max <- quantile(ds$REVDECM_t2, 0.99, na.rm = TRUE)
  }
  
  pct_th1 <- round(100 * mean(ds$REVDECM_t2 <= th1, na.rm = TRUE), 1)
  pct_th2 <- round(100 * mean(ds$REVDECM_t2 <= th2, na.rm = TRUE), 1)
  
  ggplot(ds %>% filter(REVDECM_t2 <= x_max), aes(x = REVDECM_t2, y = cdf)) +
    geom_line() +
    geom_vline(xintercept = th1, linetype = "dashed", color = "steelblue") +
    annotate(
      "text",
      x = th1 + (x_max * (-0.16)),
      y = 0.25,
      label = paste0("Seuil 1 = ", format (th1, big.mark = " "), "euros\n", "(Full -> Half)\n", pct_th1, "% sous le seuil"),
      hjust = 0,
      size = 3.2,
      color = "#FF9800"
    ) +
  
    geom_vline(xintercept = th2, linetype = "dashed", color = "#F44336") +
    annotate(
      "text",
      x = th2 + (x_max * 0.02),
      y = 0.55,
      label = paste0("Seuil 2 = ", format(th2, big.mark = " "), "euros\n",
                     "(Half -> Quarter)\n",
                     pct_th2, "% sous le seuil"),
      hjust = 0,
      size = 3.2,
      color = "#F44336"
    ) +
    scale_y_continuous(breaks = seq(0,1,0.1), limits = c(0,1)) + 
    scale_x_continuous(labels = label_number(big.mark = "")) +
    labs(
      x = "Revenu déclaré 2013",
      y= "Cumulative distribution",
      title = paste0("CDF of treatment assignement for families with at least two children - ", "(year ", year0, ")")
    )
}

p1 <- plot_cdf_income(hh_ds, year0 = 2015, children0 = 2, x_max = 200000)
p1


# ---------------------------------------------------------------------------- #
#### 11.2) Évolution du taux de bénéficiaires de l'AF ----

# Graphiques de tendance montrant l'évolution des bénéficiaires et des montants
# d'allocations familiales avant et après la réforme de 2015.

# Voir l'évolution du montant reçu d'allocations familiales dans le temps par groupe de traitement
# concrètement voir si la réforme est visible sur les données

# Montant d'AF brut
hh_ds %>%
  filter(!is.na(M_AFM), !is.na(treat_group)) %>%
  group_by(AN_REVENU, treat_group) %>%
  summarise(
    af_mean = round(mean(M_AFM, na.rm = TRUE), 0),
    af_median = round(median(M_AFM, na.rm = TRUE), 0),
    n = n(),
    .groups = "drop"
  ) %>%
  ggplot(aes(
    x = AN_REVENU,
    y = af_mean,
    color = treat_group,
    group = treat_group
  )) +
  geom_line(linewidth = 0.8) +
  geom_point(size = 2) +
  geom_vline(xintercept = 2015, linetype = "dashed", color = "grey40") +
  annotate("text", x = 2015.3, y = Inf, label = "Réforme",
           vjust = 2, hjust = 0, size = 3, color = "grey40") +
  scale_color_manual(
    values = c(
      "Full Benefits" = "steelblue",
      "Half Benefits" = "darkorange",
      "Quarter Benefits" = "red"
    ),
    name = "Groupe de traitement"
  ) +
  scale_x_continuous(breaks = 2011:2020) +
  scale_y_continuous(labels = scales::comma) +
  labs(
    x = "Année",
    y = "Allocations familiales moyennes",
    title = "Evolution des allocations familiales par groupe"
  ) +
  theme_minimal() +
  theme(legend.position = "bottom",
        panel.grid.minor = element_blank(),
        axis.text.x = element_text(angle = 45, hjust = 1)
        )


# Montant d'AF relatif au revenu disponible du menage
hh_ds %>%
  filter(!is.na(M_AFM), !is.na(treat_group),
         !is.na(REVDISPM), REVDISPM > 0) %>%
  group_by(AN_REVENU, treat_group) %>%
  summarise(
    af_share_mean   = round(mean(M_AFM / REVDISPM,   na.rm = TRUE), 4),
    af_share_median = round(median(M_AFM / REVDISPM, na.rm = TRUE), 4),
    n = n(),
    .groups = "drop"
  ) %>%
  ggplot(aes(x = AN_REVENU, y = af_share_mean,
             color = treat_group, group = treat_group)) +
  geom_line(linewidth = 0.8) +
  geom_point(size = 2) +
  geom_vline(xintercept = 2015, linetype = "dashed", color = "grey40") +
  annotate("text", x = 2015.3, y = Inf, label = "Réforme",
           vjust = 2, hjust = 0, size = 3, color = "grey40") +
  scale_color_manual(
    values = c("Full Benefits"    = "steelblue",
               "Half Benefits"    = "darkorange",
               "Quarter Benefits" = "red"),
    name = "Groupe de traitement"
  ) +
  scale_x_continuous(breaks = 2011:2020) +
  scale_y_continuous(labels = scales::percent_format(accuracy = 0.1)) +
  labs(
    x     = "Année",
    y     = "AF / revenu disponible",
    title = "Allocations familiales en % du revenu disponible par groupe"
  ) +
  theme_minimal() +
  theme(legend.position = "bottom",
        panel.grid.minor = element_blank(),
        axis.text.x = element_text(angle = 45, hjust = 1))


# Montant d'AF par enfant comme une fraction du niveau de vie du ménage (NIVVIEM = revenu disponible / unité de consommation du menage)
hh_ds %>%
  filter(!is.na(M_AFM), !is.na(treat_group),
         !is.na(NIVVIEM), NIVVIEM > 0,
         !is.na(n_children), n_children > 0) %>%
  mutate(af_per_child_share = (M_AFM / n_children) / NIVVIEM) %>%
  group_by(AN_REVENU, treat_group) %>%
  summarise(
    mean_val   = round(mean(af_per_child_share,   na.rm = TRUE), 4),
    median_val = round(median(af_per_child_share, na.rm = TRUE), 4),
    n = n(),
    .groups = "drop"
  ) %>%
  ggplot(aes(x = AN_REVENU, y = mean_val,
             color = treat_group, group = treat_group)) +
  geom_line(linewidth = 0.8) +
  geom_point(size = 2) +
  geom_vline(xintercept = 2015, linetype = "dashed", color = "grey40") +
  annotate("text", x = 2015.3, y = Inf, label = "Réforme",
           vjust = 2, hjust = 0, size = 3, color = "grey40") +
  scale_color_manual(
    values = c("Full Benefits"    = "steelblue",
               "Half Benefits"    = "darkorange",
               "Quarter Benefits" = "red"),
    name = "Groupe de traitement"
  ) +
  scale_x_continuous(breaks = 2011:2020) +
  scale_y_continuous(labels = scales::percent_format(accuracy = 0.1)) +
  labs(
    x     = "Année",
    y     = "AF par enfant / niveau de vie",
    title = "AF par enfant en % du niveau de vie par groupe"
  ) +
  theme_minimal() +
  theme(legend.position = "bottom",
        panel.grid.minor = element_blank(),
        axis.text.x = element_text(angle = 45, hjust = 1))




# ============================================================================ #
### 12) Statistiques descriptives — panel ménages ----
# ============================================================================ #

# Recodage des variables ménages, table de moyennes avant/après la réforme
# par groupe de traitement, et analyse de la stabilité du groupe de traitement.

# ---------------------------------------------------------------------------- #
#### 12.1) Recodage des variables ménages ----

# Création de dummies pour la table descriptive : femme_ref, grande_agglo, paris,
# inf_bac_ref, bac_ou_plus_ref. Recodage de I_PAUVRE50M et I_PAUVRE60M en numérique.

# Coding sommes dummies for the descriptive table
hh_ds <- hh_ds %>%
  mutate(
    I_PAUVRE50M = as.numeric(I_PAUVRE50M),
    I_PAUVRE60M = as.numeric(I_PAUVRE60M),
    
    # Dummies pour les proportions pour la table descriptive
    femme_ref = as.integer(as.character(SEXERF) == "2"),

    grande_agglo = as.integer(as.character(TU10) %in% c("7", "8")),
    paris = as.integer(as.character(TU10) == "8"),

    inf_bac_ref = case_when(!is.na(diplome_ref) ~ as.integer(diplome_ref == 1),
                        TRUE ~ NA_integer_
                        ),
    bac_ou_plus_ref = case_when(!is.na(diplome_ref) ~ as.integer(diplome_ref %in% (c("2", "3", "4"))),
                            TRUE ~ NA_integer_
                            ),

  )

    

# ---------------------------------------------------------------------------- #
#### 12.2) Table descriptive — moyennes avant/après réforme ----
# Calcul des moyennes par groupe de traitement avant et après 2015 pour les variables
# de revenu, logement et caractéristiques sociodémographiques. Calcul des différences.


# picking the variables
vars_panelA <- c(
  "REVDECM",
  "REVDECM_t2",
  "REVDISPM",
  "PFAMM",
  "M_AFM",
  "NIVVIEM",
  "I_PAUVRE60M",
  "I_PAUVRE50M",
  "AGERF",
  "CENTILE"
)


vars_panelB <- c(
  "NBWC",
  "SURFTOT",
  "NBCH"
)


vars_panelC <- c(
  "monoparental",
  "femme_ref",
  "rural",
  "grande_agglo",
  "paris",
  "inf_bac_ref",
  "bac_ou_plus_ref",
  "immigre_ref"
)



vars_all <- c(vars_panelA, vars_panelB, vars_panelC)


# computting means before and after reform
means_tbl <- hh_ds %>%
  group_by(treat_group_fixed, post) %>%
  summarise(
    n = n(),
    across(all_of(vars_all), ~ mean(.x, na.rm = TRUE)),
    .groups = "drop"
  ) %>%
  mutate(period = if_else(post == 1, "After", "Before")) %>%
  select(-post) %>%
  pivot_wider(
    names_from = period,
    values_from = c(n, all_of(vars_all))
  )

# computting differences
for (v in vars_all) {
  means_tbl[[paste0(v, "_Diff")]] <- means_tbl [[paste0(v, "_After")]] - means_tbl[[paste0(v, "_Before")]]
}


long_means <- means_tbl %>%
  select(treat_group_fixed,
         ends_with("_Before"), ends_with("_After"), ends_with("_Diff"),
         n_Before, n_After) %>%
  pivot_longer(
    cols = -c(treat_group_fixed, n_Before, n_After),
    names_to = "name",
    values_to = "value"
  ) %>%
  mutate(
    stat = str_extract(name, "(Before|After|Diff)$"),
    var = str_remove(name,"_(Before|After|Diff)$")
  ) %>%
  select(-name) %>%
  pivot_wider(names_from = stat, values_from = value) %>%
  mutate(
    Diff_fmt = paste0(round(Diff, 3)),
    Before = round(Before, 3),
    After = round(After, 3)
  )

table_hh <- long_means %>%
  select(var, treat_group_fixed, Before, After, Diff_fmt) %>%
  pivot_wider(
    names_from = treat_group_fixed,
    values_from = c(Before, After, Diff_fmt)
  )

View(table_hh)


# ---------------------------------------------------------------------------- #
#### 12.3) Stabilité du traitement — analyse de la mobilité entre groupes ----
# Part des ménages restant dans le même groupe de traitement sur toute la période,
# direction des changements observés et nombre de transitions.


# Mobilite par groupe de traitement Pre vs Post
dbGetQuery(con, "
          WITH treat_ref AS (
          SELECT ID_DIFF, treat_group AS treat_ref
          FROM panel_hh_2children
          WHERE AN_FISC = 2015
          AND REVDECM_t2 IS NOT NULL
          ),
          
          yearly_status AS (
          SELECT
          h.ID_DIFF,
          r.treat_ref,
          h.AN_FISC,
          h.treat_group,
          CASE WHEN h.treat_group = r.treat_ref THEN 1 ELSE 0 END AS in_ref_group,
          LAG(CASE WHEN h.treat_group = r.treat_ref THEN 1 ELSE 0 END)
          OVER (PARTITION BY h.ID_DIFF ORDER BY AN_FISC) AS in_ref_group_lag
          FROM panel_hh_2children h
          INNER JOIN treat_ref r ON h.ID_DIFF = r.ID_DIFF
          WHERE h.AN_FISC >= 2016
          AND h.REVDECM_t2 IS NOT NULL
          
          ),
          
          summary AS (
          SELECT
          ID_DIFF,
          treat_ref,
          MAX(CASE WHEN in_ref_group = 0 THEN 1 ELSE 0 END) AS ever_moved,
          SUM(CASE
          WHEN in_ref_group != in_ref_group_lag
          AND in_ref_group_lag IS NOT NULL
          THEN 1
          WHEN in_ref_group_lag IS NULL
          AND in_ref_group = 0 THEN 1
          ELSE 0
          END) AS n_changes,
          MODE() WITHIN GROUP (ORDER BY
          CASE WHEN in_ref_group = 0 THEN treat_group END
          ) AS main_destination
          FROM yearly_status
          GROUP BY ID_DIFF, treat_ref
          )
          
          -- Table 1 : stables et mobiles par groupe
          SELECT
          '1. Stabilite' AS bloc,
          treat_ref AS groupe,
          CASE
          WHEN ever_moved = 0 THEN 'Stable' ELSE 'Mobile' END as detail,
          COUNT(*) AS n_menages,
          ROUND(100.0 * COUNT(*) / SUM(COUNT(*)) OVER (PARTITION BY treat_ref), 1) AS pct
          FROM summary
          GROUP BY treat_ref, ever_moved
          
          UNION ALL
          
          -- Bloc 2: destination principale parmi les mobiles
          SELECT
          '2. Direction' AS bloc,
          treat_ref AS groupe,
          COALESCE(
          main_destination, 'Pas de mobilité') AS detail,
          COUNT(*) AS n_menages,
          ROUND(100.0 * COUNT(*) / SUM(COUNT(*)) OVER (PARTITION BY treat_ref), 1) AS pct
          FROM summary
          GROUP BY treat_ref, COALESCE(main_destination, 'Pas de mobilité')
          
          UNION ALL
          
          -- Bloc 3: nombre de changements parmi les mobiles
          SELECT
          '3. Nombre de changements' AS bloc,
          treat_ref AS groupe,
          CASE
          WHEN n_changes = 0 THEN '0 changement'
          WHEN n_changes = 1 THEN '1 changement'
          WHEN n_changes = 2 THEN '2 changements'
          WHEN n_changes >= 3 THEN '3+ changements'
          END AS detail,
          COUNT(*) AS n_menages,
          ROUND(100.0 * COUNT(*) / SUM(COUNT(*)) OVER (PARTITION BY treat_ref), 1) AS pct
          FROM summary
          GROUP BY treat_ref,
          CASE
          WHEN n_changes = 0 THEN '0 changement'
          WHEN n_changes = 1 THEN '1 changement'
          WHEN n_changes = 2 THEN '2 changements'
          WHEN n_changes >= 3 THEN '3+ changements'
          END
          ORDER BY bloc, treat_ref, detail
          ")



# ============================================================================ #
### 13) Statistiques descriptives — panel individus ----
# ============================================================================ #

# Recodage des variables, graphiques de tendances globales et par sous-groupes,
# tables de moyennes et premières régressions DiD sur l'emploi et les heures travaillées.

dbGetQuery(con, "
           SELECT
           n_adults,
           COUNT(*) AS n_logements,
           ROUND(100.0 * COUNT(*) / SUM(COUNT(*)) OVER (), 2) AS pct_logements,
           COUNT(*) * n_adults AS n_individus_total
           FROM (
           SELECT
           ID_FISC_LOG_DIFF,
           AN_FISC,
           COUNT(*) AS n_adults
           FROM panel_adults_2children
           GROUP BY ID_FISC_LOG_DIFF, AN_FISC
           )
           GROUP BY n_adults
           ORDER BY n_adults
           ")


# ---------------------------------------------------------------------------- #
#### 13.1) Recodage des variables individuelles ----

# Création de indiv_id, ordonnancement des facteurs catégoriels (age_ref_cat,
# youngest_child_group), nettoyage de CS1, et construction de la variable sexe.

indiv_ds <- indiv_ds %>%
  mutate(
    indiv_id = as.integer(ID_DIFF),

    # Factor ordering for categorical variables (labels computed in SQL)
    age_ref_cat = factor(age_ref_cat, levels = c(
      "Moins de 30 ans", "30-39 ans", "40-49 ans", "50 ans ou plus"
    )),
    youngest_child_group = factor(youngest_child_group, levels = c("0-2 ans", "3-9 ans", "10+ ans")),

    CS1 = case_when(
      CS1 %in% c("0", "Z", "", "9") ~ NA_character_,
      TRUE ~ CS1
    ),

    sexe = case_when(
      SEXE == 1L ~ "Homme",
      SEXE == 2L ~ "Femme",
      TRUE ~ NA_character_
    ),
  )


# Check 1: Distribution of household types
indiv_ds %>%
  count(menage_cat) %>%
  mutate(pct = round(100 * n / sum(n), 1)) %>%
  arrange(desc(n))
# Comment -> 75.7 % couples mariés / pacsés



# Check 2: Distribution of born abroad
indiv_ds %>%
  count(etranger) %>%
  mutate(pct = round(100 * n / sum(n), 1)) %>%
  arrange(desc(n))



# Check 3: Distribution of household per age of youngest child
indiv_ds %>%
  count(youngest_child_group) %>%
  mutate(pct = round(100 * n / sum(n), 1)) %>%
  arrange(desc(n))


# Check 4: Distribution of households per referent's age
indiv_ds %>%
  count(age_ref_cat) %>%
  mutate(pct = round(100 * n / sum(n), 1)) %>%
  arrange(desc(n))


# Check 5: Distribution statut d'emploi
indiv_ds %>%
  count(statut_emploi) %>%
  mutate(pct = round(100 * n / sum(n), 1)) %>%
  arrange(desc(n))


indiv_ds %>%
  filter(!is.na(treat_group)) %>%
  group_by(year) %>%
  summarise(
    pct_self_emp = round(100 * mean(self_employed == 1,
                                    na.rm = TRUE), 1),
                         
                         a_un_revenu = round(100 * mean(revenu_activite > 0,
                                                          na.rm = TRUE), 1),
                         mean_salaire = round(mean(revenu_activite[statut_emploi == "Salarié"],
                                                   na.rm = TRUE), 0),
                         mean_revenu_self_emp = round(mean(revenu_activite[statut_emploi == "Indépendant"],
                                                          na.rm = TRUE), 0),
                         .groups = "drop"
    ) %>%
  arrange(year)




# Tendances heures et jours travaillées
indiv_ds %>%
  filter(employed == 1L) %>%
  group_by(year) %>%
  summarise(
    NBHEUR = mean(NBHEUR, na.rm = TRUE),
    NBHEUR_clean = mean(NBHEUR_clean, na.rm = TRUE),
    DP = mean(DP, na.rm = TRUE),
    full_time = mean(full_time, na.rm = TRUE),
    .groups = "drop"
  ) %>%
  pivot_longer(
    cols = c(NBHEUR, NBHEUR_clean, DP),
    names_to = "variable",
    values_to = "valeur"
  ) %>%
  ggplot(aes(x=year, y=valeur, group=variable)) +
  geom_line(linewidth = 0.8, color = "black") +
  geom_point(size = 2, color = "darkorange") +
  geom_vline(xintercept = 2015, linetype = "dashed", color = "grey40") +
  annotate("text", x = 2015, y = Inf, label = "Réforme",
           vjust = 2, hjust = 0, size = 3, color = "grey40") +
  facet_wrap(~variable, scales = "free_y") +
  scale_x_continuous(breaks = 2011:2019) +
  labs(
    x = "Année",
    y = "Moyenne",
    title = "Tendances variables PANACT dans le temps"
  ) +
  theme_minimal()+
  theme(
    panel.grid.minor = element_blank(),
    axis.text.x = element_text(angle = 45, hjust = 2)
  )




indiv_ds %>%
  filter(!is.na(weekly_hours_52)) %>%
  summarise(
    n_zero = sum(weekly_hours_52 == 0),
    n_neg = sum(weekly_hours_52 < 0),
    n_sup80 = sum(weekly_hours_52 > 80),
    max_h = max(weekly_hours_52),
    pct_missing = round(100.0 * mean(is.na(weekly_hours_52)), 1)
  )


indiv_ds %>%
  filter(!is.na(employed)) %>%
  mutate(
    statut_heure = case_when (
      is.na(weekly_hours_52) ~ "NA",
      weekly_hours_52 == 0 ~ "zero",
      weekly_hours_52 > 0 ~ "positif"
    )
  ) %>%
  count(employed, statut_heure) %>%
  mutate(pct = round(100 * n / sum(n), 1)) %>%
  arrange(employed, statut_heure)



# ---------------------------------------------------------------------------- #
#### 13.2) Fonctions — agrégation SQL et visualisation ----

# Les fonctions utilisées dans les sections 13.3 et 13.4 sont définies ici,
#
# ── 1 (globale) : plot_global + table_global
#    Consomment data_for_plot_global (calculé une seule fois en 13.3).
#    Format large : une colonne par outcome, une ligne par année × groupe × sexe.
#
# ── 2 (hétérogénéités avec groupe 1 enfant) : data_for_plot_het + plot_het + table_het
#    data_for_plot_het fait un UNION ALL entre panel_adults_2children et panel_adults_1child.
#    Format long : une colonne mean_outcome, une ligne par année × groupe × sexe × facet_val.
#    table_het est partagée avec la famille 3.
#
# ── 3 (hétérogénéités sans le groupe de comparaison 1 enfant) : data_for_plot_het_no_control + plot_het_no_control
#    Calcule les moyennes uniquement dans panel_adults_2children. 
#
# ── 4 (traitement fixe) : plot_het_fixed
#    Variante en R (indiv_ds) utilisant treat_group_fixed au lieu de treat_group.


# -- 1 : tendances globales ------------------------------------------ #

plot_global <- function(data, outcome_mean, y_label = NULL, titre = NULL) {

  couleurs_groupes <- c(
    "Full Benefits"     = "steelblue",
    "Half Benefits"     = "darkorange",
    "Quarter Benefits"  = "red",
    "1 child - Full"    = "#7EC8E3",
    "1 child - Half"    = "#FFCC80",
    "1 child - Quarter" = "#EF9A9A"
  )

  linetype_sexe <- c(
    "Homme" = "dashed",
    "Femme" = "solid"
  )

  data %>%
    filter(!is.na(.data[[outcome_mean]])) %>%
    ggplot(aes(
      x        = year,
      y        = .data[[outcome_mean]],
      color    = treat_group,
      linetype = sexe,
      group    = interaction(treat_group, sexe)
    )) +
    geom_line(linewidth = 0.8) +
    geom_point(size = 2) +
    geom_vline(xintercept = 2015, linetype = "dashed", color = "grey40") +
    annotate("text", x = 2015.2, y = Inf, label = "Réforme",
             vjust = 2, hjust = 0, size = 3, color = "grey40") +
    scale_color_manual(values = couleurs_groupes, name = "Groupe") +
    scale_linetype_manual(values = linetype_sexe,  name = "Sexe") +
    scale_x_continuous(breaks = 2011:2020) +
    labs(
      x     = "Année",
      y     = y_label %||% outcome_mean,
      title = titre
    ) +
    theme_minimal() +
    theme(
      legend.position  = "bottom",
      panel.grid.minor = element_blank(),
      axis.text.x      = element_text(angle = 45, hjust = 1)
    )
}

# Pivot des données pré-agrégées au format large (année en ligne, groupe × sexe en colonne).
table_global <- function(data, outcome_col, titre = NULL) {
  data %>%
    filter(!is.na(.data[[outcome_col]])) %>%
    mutate(
      col     = paste0(treat_group, " - ", sexe),
      val_str = paste0(round(.data[[outcome_col]], 3), " (", n_total, ")")
    ) %>%
    select(year, col, val_str) %>%
    pivot_wider(names_from = col, values_from = val_str) %>%
    arrange(year) %>%
    kable(
      caption = titre,
      format  = "html",
      align   = "c"
    ) %>%
    kable_styling(
      bootstrap_options = c("striped", "hover", "condensed", "bordered"),
      full_width = TRUE,
      font_size  = 11
    )
}


# -- Famille 2 : hétérogénéités avec groupe de comparaison 1 enfant ---------- #

# UNION ALL de panel_adults_2children et panel_adults_1child ; agrège par année × groupe × sexe × facet_val.
data_for_plot_het <- function(con, outcome, facet_var, filter_expr = NULL) {

  where_clause <- if (!is.null(filter_expr)) paste0("AND (", filter_expr, ")") else ""

  sql <- sprintf("
    WITH combined AS (
      SELECT year, treat_group, SEXE,
             TRY_CAST(%s AS DOUBLE) AS outcome_val,
             CAST(%s AS VARCHAR)    AS facet_val
      FROM panel_adults_2children
      WHERE treat_group IS NOT NULL %s

      UNION ALL

      SELECT year, treat_group, SEXE,
             TRY_CAST(%s AS DOUBLE) AS outcome_val,
             CAST(%s AS VARCHAR)    AS facet_val
      FROM panel_adults_1child
      WHERE 1=1 %s
    )
    SELECT
      year,
      treat_group,
      CASE WHEN SEXE = 1 THEN 'Homme' WHEN SEXE = 2 THEN 'Femme' ELSE NULL END AS sexe,
      facet_val,
      ROUND(AVG(outcome_val), 4) AS mean_outcome,
      COUNT(*)                    AS n
    FROM combined
    WHERE SEXE IS NOT NULL
      AND facet_val IS NOT NULL
    GROUP BY year, treat_group, SEXE, facet_val
    ORDER BY year, treat_group, SEXE, facet_val
  ",
  outcome, facet_var, where_clause,
  outcome, facet_var, where_clause
  )

  dbGetQuery(con, sql)
}

plot_het <- function(data, y_label = NULL, titre = NULL) {

  couleurs_groupes <- c(
    "Full Benefits"     = "steelblue",
    "Half Benefits"     = "darkorange",
    "Quarter Benefits"  = "red",
    "1 child - Full"    = "#7EC8E3",
    "1 child - Half"    = "#FFCC80",
    "1 child - Quarter" = "#EF9A9A"
  )

  linetype_sexe <- c("Homme" = "dashed", "Femme" = "solid")

  data %>%
    filter(!is.na(mean_outcome), !is.na(facet_val)) %>%
    ggplot(aes(
      x        = year,
      y        = mean_outcome,
      color    = treat_group,
      linetype = sexe,
      group    = interaction(treat_group, sexe)
    )) +
    geom_line(linewidth = 0.8) +
    geom_point(size = 2) +
    geom_vline(xintercept = 2015, linetype = "dashed", color = "grey40") +
    annotate("text", x = 2015.2, y = Inf, label = "Réforme",
             vjust = 2, hjust = 0, size = 3, color = "grey40") +
    facet_wrap(~ facet_val, scales = "free_y") +
    scale_color_manual(values = couleurs_groupes, name = "Groupe") +
    scale_linetype_manual(values = linetype_sexe,  name = "Sexe") +
    scale_x_continuous(breaks = 2011:2020) +
    labs(
      x     = "Année",
      y     = y_label %||% "mean_outcome",
      title = titre
    ) +
    theme_minimal() +
    theme(
      legend.position  = "bottom",
      panel.grid.minor = element_blank(),
      strip.text       = element_text(face = "bold"),
      axis.text.x      = element_text(angle = 45, hjust = 1)
    )
}

# Partagée avec la famille 3 : pivot format large (année × caractéristique en ligne, groupe × sexe en colonne).
table_het <- function(data, titre = NULL) {
  data %>%
    filter(!is.na(mean_outcome)) %>%
    mutate(
      col     = paste0(treat_group, " - ", sexe),
      val_str = paste0(round(mean_outcome, 3), " (", n, ")")
    ) %>%
    rename(caracteristique = facet_val) %>%
    select(year, caracteristique, col, val_str) %>%
    pivot_wider(names_from = col, values_from = val_str) %>%
    arrange(caracteristique, year) %>%
    kable(
      caption = titre,
      format  = "html",
      align   = "c"
    ) %>%
    kable_styling(
      bootstrap_options = c("striped", "hover", "condensed", "bordered"),
      full_width = FALSE,
      font_size  = 11
    )
}


# -- Famille 3 : hétérogénéités sans groupe de comparaison ------------------- #

# Agrège uniquement panel_adults_2children (pas de groupe 1 enfant).
data_for_plot_het_no_control <- function(con, outcome, facet_var, filter_expr = NULL) {
  where_clause <- if (!is.null(filter_expr)) paste0("AND (", filter_expr, ")") else ""

  sql <- sprintf("
    WITH base AS (
      SELECT year, treat_group, SEXE,
             TRY_CAST(%s AS DOUBLE) AS outcome_val,
             CAST(%s AS VARCHAR)    AS facet_val
      FROM panel_adults_2children
      WHERE treat_group IS NOT NULL %s
    )
    SELECT year, treat_group,
      CASE WHEN SEXE = 1 THEN 'Homme' WHEN SEXE = 2 THEN 'Femme' ELSE NULL END AS sexe,
      facet_val,
      ROUND(AVG(outcome_val), 4) AS mean_outcome,
      COUNT(*)                    AS n
    FROM base
    WHERE SEXE IS NOT NULL
      AND facet_val IS NOT NULL
    GROUP BY year, treat_group, SEXE, facet_val
    ORDER BY year, treat_group, SEXE, facet_val
  ",
  outcome, facet_var, where_clause)

  dbGetQuery(con, sql)
}

plot_het_no_control <- function(data, y_label = NULL, titre = NULL) {
  data %>%
    filter(!is.na(mean_outcome), !is.na(facet_val)) %>%
    ggplot(aes(
      x        = year,
      y        = mean_outcome,
      color    = treat_group,
      linetype = sexe,
      group    = interaction(treat_group, sexe)
    )) +
    geom_line(linewidth = 0.8) +
    geom_point(size = 2) +
    geom_vline(xintercept = 2015, linetype = "dashed", color = "grey40") +
    facet_wrap(~ facet_val, scales = "free_y") +
    scale_color_manual(
      values = c(
        "Full Benefits" = "#2196F3",
        "Half Benefits" = "#FF9800",
        "Quarter Benefits" = "#F44336"
      ),
      name = "Groupe de traitement"
    ) +
    scale_x_continuous(breaks = 2011:2020) +
    labs(
      x     = "Année",
      y     = y_label %||% "mean_outcome",
      title = titre
    ) +
    theme_minimal() +
    theme(
      legend.position  = "bottom",
      panel.grid.minor = element_blank(),
      strip.text       = element_text(face = "bold"),
      axis.text.x      = element_text(angle = 45, hjust = 1)
    )
}


# -- Famille 4 : traitement fixe --------------------------------------------- #

# Variante utilisant treat_group_fixed (groupe stable dans le temps) et indiv_ds en mémoire.
plot_het_fixed <- function(data,
                          outcome,
                          facet_var,
                          titre = NULL,
                          y_label = NULL) {

  ds <- data %>%
    filter(
      !is.na(treat_group_fixed),
      !is.na(.data[[outcome]]),
      !is.na(.data[[facet_var]]),
      !is.na(sexe)
    ) %>%
    group_by(year, treat_group_fixed, .data[[facet_var]], sexe) %>%
    summarise(
      mean_outcome = mean(.data[[outcome]], na.rm = TRUE),
      n = n(),
      .groups = "drop"
    ) %>%
    rename(facet = .data[[facet_var]])

  ggplot(ds, aes(
    x = year,
    y = mean_outcome,
    color = treat_group_fixed,
    linetype = sexe,
    group = interaction(treat_group_fixed, sexe)
  )) +
    geom_line(linewidth = 0.8) +
    geom_point(size = 2) +
    geom_vline(
      xintercept = 2015,
      linetype = "dashed",
      color = "grey40"
    ) +
    facet_wrap(~ facet, scales = "free_y") +
    scale_color_manual(
      values = c(
        "Full Benefits" = "#2196F3",
        "Half Benefits" = "#FF9800",
        "Quarter Benefits" = "#F44336"
      ),
      name = "Groupe de traitement"
    ) +
    scale_x_continuous(breaks = 2011:2020) +
    labs(
      x = "Année",
      y = y_label %||% outcome,
      title = titre %||% paste(outcome, "par", facet_var, "et sexe")
    ) +
    theme_minimal() +
    theme(
      legend.position = "bottom",
      panel.grid.minor = element_blank(),
      strip.text = element_text(face = "bold"),
      axis.text.x = element_text(angle = 45, hjust = 1)
    )
}


# ---------------------------------------------------------------------------- #
#### 13.3) Résultats — tendances globales ----

# data_for_plot_global est calculé une seule fois (requête DuckDB en format large)
# puis passé à table_global et plot_global pour chaque outcome.

data_for_plot_global <- dbGetQuery(con, "
  WITH combined AS (
    SELECT year, treat_group, SEXE,
           employed, full_time, weekly_hours_52, weekly_hours_e, weekly_hours_se,
           revenu_activite, TRY_CAST(YSALI AS DOUBLE) AS YSALI
    FROM panel_adults_2children
    WHERE treat_group IS NOT NULL

    UNION ALL

    SELECT year, treat_group, SEXE,
           employed, full_time, weekly_hours_52, weekly_hours_e, weekly_hours_se,
           revenu_activite, TRY_CAST(YSALI AS DOUBLE) AS YSALI
    FROM panel_adults_1child
  )
  SELECT
    year,
    treat_group,
    CASE WHEN SEXE = 1 THEN 'Homme' WHEN SEXE = 2 THEN 'Femme' ELSE NULL END AS sexe,

    COUNT(*)               AS n_total,
    COUNT(employed)        AS n_employed,
    COUNT(weekly_hours_52) AS n_hours,

    ROUND(AVG(employed),                                        4) AS employed_mean,
    ROUND(AVG(full_time),                                       4) AS full_time_mean,
    ROUND(AVG(weekly_hours_52),                                 2) AS hours_mean,
    ROUND(AVG(weekly_hours_e),                                  2) AS hours_e_mean,
    ROUND(AVG(weekly_hours_se),                                 2) AS hours_se_mean,
    ROUND(AVG(CASE WHEN employed = 1 THEN revenu_activite END), 0) AS revenu_activite_mean,
    ROUND(AVG(CASE WHEN employed = 1 THEN YSALI END),           0) AS wage_mean

  FROM combined
  WHERE SEXE IS NOT NULL
  GROUP BY year, treat_group, SEXE
  ORDER BY year, treat_group, SEXE
")


table_global(data_for_plot_global, "employed_mean",        titre = "Taux d'emploi par groupe de traitement et sexe")
table_global(data_for_plot_global, "hours_mean",           titre = "Heures travaillées par semaine par groupe et sexe")
table_global(data_for_plot_global, "full_time_mean",       titre = "Taux temps plein par groupe et sexe")
table_global(data_for_plot_global, "revenu_activite_mean", titre = "Revenu d'activité par groupe et sexe")
table_global(data_for_plot_global, "wage_mean",            titre = "Revenu salarial par groupe et sexe")

# Taux d'emploi
plot_global(
  data_for_plot_global,
  "employed_mean",
  y_label = "Taux d'emploi",
  titre   = "Taux d'emploi par groupe et sexe"
)

# Heures / semaine (NBHEUR_clean + S_NBHEUR_clean) / 52
plot_global(
  data_for_plot_global,
  "hours_mean",
  y_label = "Nombre d'heures",
  titre   = "Heures travaillees par semaine par groupe et sexe"
)

# Revenu d'activité (salariés + indépendants uniquement)
plot_global(
  data_for_plot_global,
  "revenu_activite_mean",
  y_label = "Revenu d'activité moyen",
  titre   = "Revenu d'activité par groupe et sexe (salariés + indépendants)"
)

plot_global(
  data_for_plot_global,
  "full_time_mean",
  y_label = "Taux temps plein",
  titre   = "Taux temps plein par groupe et sexe"
)

plot_global(
  data_for_plot_global,
  "wage_mean",
  y_label = "Salaire moyen (YSALI)",
  titre   = "Revenu salarial (employes uniquement) par groupe et sexe"
)


# ---------------------------------------------------------------------------- #
#### 13.4) Résultats — hétérogénéités ----

# Pour chaque dimension : table puis graphique, d'abord sans groupe de comparaison
# puis avec groupe 1 enfant (famille 2).


##### Type de ménage ----


## Taux d'emploi

# Without the 1 kid control group
table_het(
  data_for_plot_het_no_control(con, "employed", "menage_cat"),
  titre = "Taux d'emploi selon le type de ménage"
)
plot_het_no_control(
  data_for_plot_het_no_control(con, "employed", "menage_cat"),
  y_label = "Taux d'emploi",
  titre   = "Taux d'emploi selon le type de ménage"
)


# With the 1 kid control group
table_het(
  data_for_plot_het(con, "employed", "menage_cat"),
  titre = "Taux d'emploi selon le type de ménage (avec groupe 1 enfant)"
)
plot_het(
  data_for_plot_het(con, "employed", "menage_cat"),
  y_label = "Taux d'emploi",
  titre   = "Taux d'emploi selon le type de ménage (avec groupe 1 enfant)"
)


## Heures travaillées

# Without the 1 kid control group
table_het(
  data_for_plot_het_no_control(con, "weekly_hours_52", "menage_cat"),
  titre = "Heures travaillées par semaine selon le type de ménage"
)
plot_het_no_control(
  data_for_plot_het_no_control(con, "weekly_hours_52", "menage_cat"),
  y_label = "Heures travaillées",
  titre   = "Heures travaillées par semaine selon le type de ménage"
)


# With the 1 kid control group
table_het(
  data_for_plot_het(con, "weekly_hours_52", "menage_cat"),
  titre = "Heures travaillées selon le type de ménage (avec groupe 1 enfant)"
)
plot_het(
  data_for_plot_het(con, "weekly_hours_52", "menage_cat"),
  y_label = "Heures travaillées",
  titre   = "Heures travaillées selon le type de ménage (avec groupe 1 enfant)"
)

## Temps plein

# Without the 1 kid control group
table_het(
  data_for_plot_het_no_control(con, "full_time", "menage_cat"),
  titre = "Taux à temps plein selon type de ménage"
)
plot_het_no_control(
  data_for_plot_het_no_control(con, "full_time", "menage_cat"),
  y_label = "Taux à temps plein",
  titre   = "Taux à temps plein selon type de ménage"
)

# With the 1 kid control group
table_het(
  data_for_plot_het(con, "full_time", "menage_cat"),
  titre = "Taux à temps plein selon type de ménage (avec groupe 1 enfant)"
)
plot_het(
  data_for_plot_het(con, "full_time", "menage_cat"),
  y_label = "Taux à temps plein",
  titre   = "Taux à temps plein selon type de ménage (avec groupe 1 enfant)"
)


## Salaire (donc seulement les salariés)

# Without the 1 kid control group
table_het(
  data_for_plot_het_no_control(con, "YSALI", "menage_cat"),
  titre = "Revenu du travail selon type de ménage"
)
plot_het_no_control(
  data_for_plot_het_no_control(con, "YSALI", "menage_cat"),
  y_label = "Salaire",
  titre   = "Revenu du travail selon type de ménage"
)

# With the 1 kid control group
table_het(
  data_for_plot_het(con, "YSALI", "menage_cat"),
  titre = "Revenu du travail selon type de ménage (avec groupe 1 enfant)"
)
plot_het(
  data_for_plot_het(con, "YSALI", "menage_cat"),
  y_label = "Salaire",
  titre   = "Revenu du travail selon type de ménage (avec groupe 1 enfant)"
)



##### Âge du plus jeune enfant ----

## Taux d'emploi

# Without the 1 kid control group
table_het(
  data_for_plot_het_no_control(con, "employed", "youngest_child_group"),
  titre = "Taux d'emploi selon l'âge du plus jeune enfant"
)
plot_het_no_control(
  data_for_plot_het_no_control(con, "employed", "youngest_child_group"),
  y_label = "Taux d'emploi",
  titre   = "Taux d'emploi selon l'age du plus jeune enfant"
)

# With the 1 kid control group
table_het(
  data_for_plot_het(con, "employed", "youngest_child_group"),
  titre = "Taux d'emploi selon l'âge du plus jeune enfant (avec groupe 1 enfant)"
)
plot_het(
  data_for_plot_het(con, "employed", "youngest_child_group"),
  y_label = "Taux d'emploi",
  titre   = "Taux d'emploi selon l'âge du plus jeune enfant (avec groupe 1 enfant)"
)

## Heures travaillées

# Without the 1 kid control group
table_het(
  data_for_plot_het_no_control(con, "weekly_hours_52", "youngest_child_group"),
  titre = "Heures travaillées par semaine selon l'âge du plus jeune enfant"
)
plot_het_no_control(
  data_for_plot_het_no_control(con, "weekly_hours_52", "youngest_child_group"),
  y_label = "Heures travaillées",
  titre   = "Heures travaillées par semaine selon age du plus jeune enfant"
)

# With the 1 kid control group
table_het(
  data_for_plot_het(con, "weekly_hours_52", "youngest_child_group"),
  titre = "Heures travaillées selon l'âge du plus jeune enfant (avec groupe 1 enfant)"
)
plot_het(
  data_for_plot_het(con, "weekly_hours_52", "youngest_child_group"),
  y_label = "Heures travaillées",
  titre   = "Heures travaillées selon l'âge du plus jeune enfant (avec groupe 1 enfant)"
)

## Temps plein

# Without the 1 kid control group
table_het(
  data_for_plot_het_no_control(con, "full_time", "youngest_child_group"),
  titre = "Taux à temps plein selon age du plus jeune enfant"
)
plot_het_no_control(
  data_for_plot_het_no_control(con, "full_time", "youngest_child_group"),
  y_label = "Taux à temps plein",
  titre   = "Taux à temps plein selon age du plus jeune enfant"
)

# With the 1 kid control group
table_het(
  data_for_plot_het(con, "full_time", "youngest_child_group"),
  titre = "Taux à temps plein selon l'âge du plus jeune enfant (avec groupe 1 enfant)"
)
plot_het(
  data_for_plot_het(con, "full_time", "youngest_child_group"),
  y_label = "Taux à temps plein",
  titre   = "Taux à temps plein selon l'âge du plus jeune enfant (avec groupe 1 enfant)"
)



##### Âge du référent fiscal ----

## Taux d'emploi

# Without the 1 kid control group
table_het(
  data_for_plot_het_no_control(con, "employed", "age_ref_cat"),
  titre = "Taux d'emploi selon age du référent"
)
plot_het_no_control(
  data_for_plot_het_no_control(con, "employed", "age_ref_cat"),
  y_label = "Taux d'emploi",
  titre   = "Taux d'emploi selon age du référent"
)

# With the 1 kid control group
table_het(
  data_for_plot_het(con, "employed", "age_ref_cat"),
  titre = "Taux d'emploi selon l'âge du référent (avec groupe 1 enfant)"
)
plot_het(
  data_for_plot_het(con, "employed", "age_ref_cat"),
  y_label = "Taux d'emploi",
  titre   = "Taux d'emploi selon l'âge du référent (avec groupe 1 enfant)"
)

## Heures travaillées

# Without the 1 kid control group
table_het(
  data_for_plot_het_no_control(con, "weekly_hours_52", "age_ref_cat"),
  titre = "Heures travaillées par semaine selon age du référent"
)
plot_het_no_control(
  data_for_plot_het_no_control(con, "weekly_hours_52", "age_ref_cat"),
  y_label = "Heures travaillées",
  titre   = "Heures travaillées par semaine selon age du référent"
)


# With the 1 kid control group
table_het(
  data_for_plot_het(con, "weekly_hours_52", "age_ref_cat"),
  titre = "Heures travaillées selon l'âge du référent (avec groupe 1 enfant)"
)
plot_het(
  data_for_plot_het(con, "weekly_hours_52", "age_ref_cat"),
  y_label = "Heures travaillées",
  titre   = "Heures travaillées selon l'âge du référent (avec groupe 1 enfant)"
)

## Temps plein

# Without the 1 kid control group
table_het(
  data_for_plot_het_no_control(con, "full_time", "age_ref_cat"),
  titre = "Taux à temps plein selon age du référent"
)
plot_het_no_control(
  data_for_plot_het_no_control(con, "full_time", "age_ref_cat"),
  y_label = "Taux à temps plein",
  titre   = "Taux à temps plein selon age du référent"
)

# With the 1 kid control group
table_het(
  data_for_plot_het(con, "full_time", "age_ref_cat"),
  titre = "Taux à temps plein selon l'âge du référent (avec groupe 1 enfant)"
)
plot_het(
  data_for_plot_het(con, "full_time", "age_ref_cat"),
  y_label = "Taux à temps plein",
  titre   = "Taux à temps plein selon l'âge du référent (avec groupe 1 enfant)"
)



##### Rural / urbain ----

## Taux d'emploi

# Without the 1 kid control group
table_het(
  data_for_plot_het_no_control(con, "employed", "rural"),
  titre = "Taux d'emploi par géographie (1 = rural)"
)
plot_het_no_control(
  data_for_plot_het_no_control(con, "employed", "rural"),
  y_label = "Taux d'emploi",
  titre   = "Taux d'emploi par géographie (1 = rural)"
)

# With the 1 kid control group
table_het(
  data_for_plot_het(con, "employed", "rural"),
  titre = "Taux d'emploi par géographie (avec groupe 1 enfant)"
)
plot_het(
  data_for_plot_het(con, "employed", "rural"),
  y_label = "Taux d'emploi",
  titre   = "Taux d'emploi par géographie (avec groupe 1 enfant)"
)

## Heures travaillées

# Without the 1 kid control group
table_het(
  data_for_plot_het_no_control(con, "weekly_hours_52", "rural"),
  titre = "Heures travaillées par semaine selon géographie (1 = rural)"
)
plot_het_no_control(
  data_for_plot_het_no_control(con, "weekly_hours_52", "rural"),
  y_label = "Nombres d'heures",
  titre   = "Heures travaillées par semaine selon géographie (1= rural)"
)


# With the 1 kid control group
table_het(
  data_for_plot_het(con, "weekly_hours_52", "rural"),
  titre = "Heures travaillées par géographie (avec groupe 1 enfant)"
)
plot_het(
  data_for_plot_het(con, "weekly_hours_52", "rural"),
  y_label = "Nombres d'heures",
  titre   = "Heures travaillées par géographie (avec groupe 1 enfant)"
)



##### Niveau de diplôme ----

## Taux d'emploi

# Without the 1 kid control group
table_het(
  data_for_plot_het_no_control(con, "employed", "diplome_label"),
  titre = "Taux d'emploi par niveau de diplôme"
)
plot_het_no_control(
  data_for_plot_het_no_control(con, "employed", "diplome_label"),
  y_label = "Taux d'emploi",
  titre   = "Taux d'emploi par niveau de diplome"
)


# With the 1 kid control group
table_het(
  data_for_plot_het(con, "employed", "diplome_label"),
  titre = "Taux d'emploi par niveau de diplôme (avec groupe 1 enfant)"
)
plot_het(
  data_for_plot_het(con, "employed", "diplome_label"),
  y_label = "Taux d'emploi",
  titre   = "Taux d'emploi par niveau de diplome (avec groupe 1 enfant)"
)


## Heures travaillées

# Without the 1 kid control group
table_het(
  data_for_plot_het_no_control(con, "weekly_hours_52", "diplome_label"),
  titre = "Heures travaillées par semaine selon le niveau de diplôme"
)
plot_het_no_control(
  data_for_plot_het_no_control(con, "weekly_hours_52", "diplome_label"),
  y_label = "Nombres d'heures",
  titre   = "Heures travaillées par semaine selon le niveau de diplome"
)


# With the 1 kid control group
table_het(
  data_for_plot_het(con, "weekly_hours_52", "diplome_label"),
  titre = "Heures travaillées par niveau de diplôme (avec groupe 1 enfant)"
)
plot_het(
  data_for_plot_het(con, "weekly_hours_52", "diplome_label"),
  y_label = "Nombres d'heures",
  titre   = "Heures travaillées par niveau de diplome (avec groupe 1 enfant)"
)



##### Né à l'étranger ----

## Taux d'emploi

# Without the 1 kid control group
table_het(
  data_for_plot_het_no_control(con, "employed", "etranger"),
  titre = "Taux d'emploi selon lieu de naissance (1 = à l'étranger)"
)
plot_het_no_control(
  data_for_plot_het_no_control(con, "employed", "etranger"),
  y_label = "Taux d'emploi",
  titre   = "Taux d'emploi selon lieu de naissance de l'individu (1 = à l'étranger)"
)


# With the 1 kid control group
table_het(
  data_for_plot_het(con, "employed", "etranger"),
  titre = "Taux d'emploi selon lieu de naissance (avec groupe 1 enfant)"
)
plot_het(
  data_for_plot_het(con, "employed", "etranger"),
  y_label = "Taux d'emploi",
  titre   = "Taux d'emploi selon lieu de naissance (avec groupe 1 enfant)"
)

## Heures travaillées

# Without the 1 kid control group
table_het(
  data_for_plot_het_no_control(con, "weekly_hours_52", "etranger"),
  titre = "Heures travaillées par semaine selon lieu de naissance (1 = à l'étranger)"
)
plot_het_no_control(
  data_for_plot_het_no_control(con, "weekly_hours_52", "etranger"),
  y_label = "Nombres d'heures",
  titre   = "Heures travaillées par semaine selon lieu de naissance de l'individu (1 = à l'étranger)"
)


# With the 1 kid control group
table_het(
  data_for_plot_het(con, "weekly_hours_52", "etranger"),
  titre = "Heures travaillées selon lieu de naissance (avec groupe 1 enfant)"
)
plot_het(
  data_for_plot_het(con, "weekly_hours_52", "etranger"),
  y_label = "Nombres d'heures",
  titre   = "Heures travaillées selon lieu de naissance (avec groupe 1 enfant)"
)



##### Statut d'emploi ----

# Revenu d'activité
table_het(
  data_for_plot_het_no_control(con, "revenu_activite", "statut_emploi",
                               filter_expr = "statut_emploi IN ('Salarié', 'Indépendant')"),
  titre = "Revenu d'activité par statut d'emploi"
)
plot_het_no_control(
  data_for_plot_het_no_control(con, "revenu_activite", "statut_emploi",
                               filter_expr = "statut_emploi IN ('Salarié', 'Indépendant')"),
  y_label = "Revenu d'activité moyen",
  titre   = "Revenu d'activité par statut d'emploi"
)

table_het(
  data_for_plot_het(con, "revenu_activite", "statut_emploi",
                    filter_expr = "statut_emploi IN ('Salarié', 'Indépendant')"),
  titre = "Revenu d'activité par statut d'emploi (avec groupe 1 enfant)"
)
plot_het(
  data_for_plot_het(con, "revenu_activite", "statut_emploi",
                    filter_expr = "statut_emploi IN ('Salarié', 'Indépendant')"),
  y_label = "Revenu d'activité moyen",
  titre   = "Revenu d'activité par statut d'emploi (avec groupe 1 enfant)"
)

# Heures travaillées (NBHEUR salariés, S_NBHEUR indépendants)
table_het(
  data_for_plot_het_no_control(con,
    outcome     = "IF(statut_emploi = 'Salarié', weekly_hours_e, weekly_hours_se)",
    facet_var   = "statut_emploi",
    filter_expr = "statut_emploi IN ('Salarié', 'Indépendant')"),
  titre = "Heures travaillées par statut d'emploi (NBHEUR / S_NBHEUR)"
)
plot_het_no_control(
  data_for_plot_het_no_control(con,
    outcome     = "IF(statut_emploi = 'Salarié', weekly_hours_e, weekly_hours_se)",
    facet_var   = "statut_emploi",
    filter_expr = "statut_emploi IN ('Salarié', 'Indépendant')"),
  y_label = "Heures travaillées par semaine",
  titre   = "Nombres d'heures (NBHEUR pour salariés, S_NBHEUR pour indépendants)"
)

table_het(
  data_for_plot_het(con,
    outcome     = "IF(statut_emploi = 'Salarié', weekly_hours_e, weekly_hours_se)",
    facet_var   = "statut_emploi",
    filter_expr = "statut_emploi IN ('Salarié', 'Indépendant')"),
  titre = "Heures travaillées par statut d'emploi (avec groupe 1 enfant)"
)
plot_het(
  data_for_plot_het(con,
    outcome     = "IF(statut_emploi = 'Salarié', weekly_hours_e, weekly_hours_se)",
    facet_var   = "statut_emploi",
    filter_expr = "statut_emploi IN ('Salarié', 'Indépendant')"),
  y_label = "Heures travaillées par semaine",
  titre   = "Heures par statut d'emploi (avec groupe 1 enfant)"
)


##### Traitement fixe ----

plot_het_fixed(
  indiv_ds, "employed", "menage_cat",
  titre   = "Taux d'emploi par type de ménage",
  y_label = "Taux d'emploi"
)

# ---------------------------------------------------------------------------- #
#### Outcomes pour la table descriptive individus ----

outcomes <- (c("age", 
               "inf_bac", 
               "bac_ouplus", 
               "etranger", 
               "employed", 
               "full_time", 
               "self_employed", 
               "more_than_one_job", 
               "weekly_hours_52", 
               "revenu_activite"))

# Function making panel with means before vs after
make_panel <- function(data, panel_name) {
  data %>%
    select(treat_group, post, all_of(outcomes)) %>%
    pivot_longer(cols = all_of(outcomes),
                 names_to = "variable", values_to = "value") %>%
    group_by(treat_group, variable, post) %>%
    summarise(
      mean = mean(value, na.rm = TRUE),
      n = sum(!is.na(value)),
      .groups = "drop"
    ) %>%
    pivot_wider(names_from = post, values_from = c(mean, n), names_sep = "_") %>%
    mutate(
      before = round(mean_0, 3), after = round(mean_1, 3), diff = round(mean_1 - mean_0, 3),
      n_before = n_0, n_after = n_1,
      Panel = panel_name
    ) %>%
    select(Panel, variable, treat_group, before, after, diff, n_before, n_after) %>%
    arrange(variable, treat_group)
}


tab_all <- make_panel(indiv_ds, "Panel A: All")
tab_men <- make_panel(indiv_ds %>% filter(SEXE==1), "Panel B: Men")
tab_women <- make_panel(indiv_ds %>% filter(SEXE==2), "Panel C: Women")

# Stacking tables
table_indiv <- bind_rows(tab_all, tab_men, tab_women)

# ---------------------------------------------------------------------------- #
#### 13.5) Table descriptive individus — moyennes avant/après réforme ----

# Tableau empilant les moyennes par groupe de traitement (tous, hommes, femmes)
# avant et après la réforme pour les principales variables de résultats.
View(table_indiv)



# ============================================================================ #
### 14) Régressions DiD — spécification principale ----
# ============================================================================ #

# Régressions diff in diff avec effets fixes individus et année
# Labor outcomes: Taux d'emploi (marge extensive), heures travcaillées (marge intensive)
# Résultats présentés pour l'échantillon complet puis par sexe.


# ---------------------------------------------------------------------------- #
#### 14.1) Résultats globaux ----

# Estimation et affichage des résultats DiD pour l'ensemble de l'échantillon,
# les hommes et les femmes séparément.

res_half <- feols(
  c(employed, weekly_hours_52) ~
    treat_half * post | indiv_id + year,
  data = indiv_ds,
  cluster = ~indiv_id,
  fsplit = ~sexe
)

res_qtr <- feols(
  c(employed, weekly_hours_52) ~
    treat_quarter * post | indiv_id + year,
  data = indiv_ds,
  cluster = ~indiv_id,
  fsplit = ~sexe
)

# Results
etable(
  res_half[sample = "Full sample"],
  res_qtr[sample = "Full sample"],
  cluster = ~indiv_id
)

etable(
  res_half[sample = "Homme"],
  res_qtr[sample = "Homme"],
  cluster = ~indiv_id
)

etable(
  res_half[sample = "Femme"],
  res_qtr[sample = "Femme"],
  cluster = ~indiv_id
)


# ---------------------------------------------------------------------------- #
#### 14.2) Hétérogénéités — statut matrimonial ----
# Estimation des résultats DiD par statut de famille monoparentale.

res_half <- feols(
  c(employed, weekly_hours_52) ~
    treat_half * post | indiv_id + year,
  data = indiv_ds,
  cluster = ~indiv_id,
  fsplit = ~monoparental
)

res_qtr <- feols(
  c(employed, weekly_hours_52) ~
    treat_half * post | indiv_id + year,
  data = indiv_ds,
  cluster = ~indiv_id,
  fsplit = ~monoparental
)


etable(
  res_half[sample = "1"],
  res_qtr[sample = "1"],
  cluster = ~indiv_id
)





# ============================================================================ #
## Annexe B) Code expérimental (version antérieure sans fixest) ----
# ============================================================================ #

# Ce bloc contient une version antérieure de l'analyse DiD et des études
# d'événement, écrite avant l'intégration de fixest. Il utilise les objets
# df et df_fixed issus d'une structure de données plus ancienne. Archive uniquement.


# ============================================================================ #
# == B.1) DiD dynamique ==================================================== #
# ============================================================================ #
### B.1) DiD dynamique ----
# Régressions DiD estimées outcome par outcome via fit_set. Présentation des
# résultats avec modelsummary et kableExtra, séparément pour hommes et femmes.

controls <- c("age", "age2")

outcomes_i_did <- c("employed", "weekly_hours_52", "full_time", "yearly_hours_worked")

fit_set <- function(data, treat_var) {
  lapply(outcomes_i_did, function(y) {
    fm1 <- as.formula(paste0(
      y, " ~ ", treat_var, " * post + ", paste(controls, collapse = "+"),
      " | indiv_id + year"
    ))
    feols(fm1, data = data, cluster = ~indiv_id)
  })
}

# Half benefits vs Full

mods_half_all <- fit_set(df, "treat_half")
mods_half_men <- fit_set(filter(df, masculin == 1), "treat_half")
mods_half_women <- fit_set(filter(df, masculin == 0), "treat_half")



# Quarter benefits vs Full

mods_qtr_all <- fit_set(df, "treat_quarter")
mods_qtr_men <- fit_set(filter(df, masculin == 1), "treat_quarter")
mods_qtr_women <- fit_set(filter(df, masculin == 0), "treat_quarter")



# ---------------------------------------------------------------------------- #
#### Présentation des résultats DiD ----


# 1) Interleave models

interleave <- function(a, b) {
  stopifnot(length(a) == length(b))
  out <- vector("list", 2 * length(a))
  for (i in seq_along(a)){
    out[[2*i - 1]] <- a[[i]]
    out[[2*i]] <- b[[i]]
  }
  out
}


# Column headers
outcomes_labels <- c(
  employed = "Employment",
  weekly_hours_52 = "Hours Worked /w",
  full_time = "Full Time",
  yearly_hours_worked = "Hours worked /y")


make_colnames <- function(outcomes_vec) {
  labs <- outcomes_labels[outcomes_vec]
  as.vector(rbind(
    paste0(labs, "(a) Half Benefits"),
    paste0(labs, "(b) Quarter Benefits")
  ))
}


coef_map <- c(
  "treat_half"              ="Half Benefits",
  "treat_quarter"           ="Quarter Benefits",
  "post"                    ="Post",
  "treat_half:post"         ="Post x Half Benefits",
  "treat_quarter:post"      ="Post x Quarter Benefits"
)


make_extralines <- function(data, models, outcomes_vec, colnames_vec) {
  mdv <- numeric(0)
  
  for (y in outcomes_vec) {
    
    mdv <- c(mdv,
             data %>% filter(treat_half == 1, post == 0) %>% summarise(m = mean(.data[[y]], na.rm = TRUE)) %>% pull(m),
             data %>% filter(treat_quarter == 1, post == 0) %>% summarise(m = mean(.data[[y]], na.rm = TRUE)) %>% pull(m))
  }
  
  obs <- sapply(models, nobs)
  
  row_df <- function(term, values) {
    out <- as.data.frame(as.list(values), stringsAsFactors = FALSE)
    names(out) <- colnames_vec
    cbind(term = term, out, stringsAsFactors = FALSE)
  }
  
  rbind(
    row_df("Mean Dep. Var", round(mdv, 3)),
    row_df("Observations", obs),
    row_df("Individual FE", rep("Yes", length(colnames_vec))),
    row_df("Year FE", rep("Yes", length(colnames_vec)))
  )
}



mods_all <- interleave(mods_half_all, mods_qtr_all)
mods_men <- interleave(mods_half_men, mods_qtr_men)
mods_women <- interleave(mods_half_women, mods_qtr_women)

col_names <- make_colnames(outcomes_i_did)

add_all <- make_extralines(df, mods_all, outcomes_i_did, col_names)
add_men <- make_extralines(filter(df, masculin == 1), mods_men, outcomes_i_did, col_names)
add_women <- make_extralines(filter(df, masculin == 0), mods_women, outcomes_i_did, col_names)



render_panel <- function(models, add_rows_df, panel_title) {
  header1 <- c(" " = 1)
  for(y in outcomes_i_did) header1[[outcomes_labels[[y]] ]] <- 2
  
  modelsummary(
    models,
    coef_map = coef_map,
    statistic = "std.error",
    stars = c("*"=.10, "**"=.05, "***"=.01),
    fmt = 3,
    gof_omit = ".*",
    add_rows = add_rows_df,
    colnames = col_names,
    output = "kableExtra",
    escape = FALSE
  ) %>%
    kableExtra::kable_styling(full_width = FALSE) %>%
    kableExtra::add_header_above(header1, bold = TRUE) %>%
    kableExtra::row_spec(0, bold = TRUE) %>%
    kableExtra::add_header_above(setNames(1 + 2*length(outcomes_i_did), panel_title), bold =TRUE)
}

tab_A <- render_panel(mods_all, add_all, "Panel A: All individuals")
tab_B <- render_panel(mods_men, add_men, "Panel B: Men")
tab_C <- render_panel(mods_women, add_women, "Panel C: Women")


# ---------------------------------------------------------------------------- #
#### B.1.1) Résultats ----

tab_A  # All individuals
tab_B  # Men
tab_C  # Women



# ============================================================================ #
# == B.2) DiD fixe ========================================================= #
# ============================================================================ #
### B.2) DiD fixe ----
# Régressions DiD avec groupe de traitement fixé à la première année d'observation
# (treat_group_fixed), pour tester la robustesse aux changements de groupe.


mods_half_all_fixed <- fit_set(df_fixed, "treat_half_fixed")
mods_half_men_fixed <- fit_set(filter(df_fixed, masculin == 1), "treat_half_fixed")
mods_half_women_fixed <- fit_set(filter(df_fixed, masculin == 0), "treat_half_fixed")



# Quarter benefits vs Full

mods_qtr_all_fixed <- fit_set(df_fixed, "treat_quarter_fixed")
mods_qtr_men_fixed <- fit_set(filter(df_fixed, masculin == 1), "treat_quarter_fixed")
mods_qtr_women_fixed <- fit_set(filter(df_fixed, masculin == 0), "treat_quarter_fixed")


coef_map <- c(
  "treat_half_fixed"              = "Half Benefits",
  "treat_quarter_fixed"           = "Quarter Benefits",
  "post"                          = "Post",
  "treat_half_fixed:post"         = "Post x Half Benefits",
  "treat_quarter_fixed:post"      = "Post x Quarter Benefits"
)


make_extralines <- function(data, models, outcomes_vec, colnames_vec) {
  mdv <- numeric(0)
  
  for (y in outcomes_vec) {
    
    mdv <- c(mdv,
             data %>% filter(treat_half_fixed == 1, post == 0) %>% summarise(m = mean(.data[[y]], na.rm = TRUE)) %>% pull(m),
             data %>% filter(treat_quarter_fixed == 1, post == 0) %>% summarise(m = mean(.data[[y]], na.rm = TRUE)) %>% pull(m))
  }
  
  obs <- sapply(models, nobs)
  
  row_df <- function(term, values) {
    out <- as.data.frame(as.list(values), stringsAsFactors = FALSE)
    names(out) <- colnames_vec
    cbind(term = term, out, stringsAsFactors = FALSE)
  }
  
  rbind(
    row_df("Mean Dep. Var", round(mdv, 3)),
    row_df("Observations", obs),
    row_df("Individual FE", rep("Yes", length(colnames_vec))),
    row_df("Year FE", rep("Yes", length(colnames_vec)))
  )
}



mods_all_fixed <- interleave(mods_half_all_fixed, mods_qtr_all_fixed)
mods_men_fixed <- interleave(mods_half_men_fixed, mods_qtr_men_fixed)
mods_women_fixed <- interleave(mods_half_women_fixed, mods_qtr_women_fixed)

col_names <- make_colnames(outcomes_i_did)

add_all_fixed <- make_extralines(df_fixed, mods_all_fixed, outcomes_i_did, col_names)
add_men_fixed <- make_extralines(filter(df_fixed, masculin == 1), mods_men_fixed, outcomes_i_did, col_names)
add_women_fixed <- make_extralines(filter(df_fixed, masculin == 0), mods_women_fixed, outcomes_i_did, col_names)


tab_A_fixed <- render_panel(mods_all_fixed, add_all_fixed, "Panel A: All individuals")
tab_B_fixed <- render_panel(mods_men_fixed, add_men_fixed, "Panel B: Men")
tab_C_fixed <- render_panel(mods_women_fixed, add_women_fixed, "Panel C: Women")

# ---------------------------------------------------------------------------- #
#### B.2.1) Résultats ----

tab_A_fixed  # All individuals
tab_B_fixed  # Men
tab_C_fixed  # Women




# ============================================================================ #
### B.3) Event study dynamique ----
# ============================================================================ #

# Estimation des coefficients événementiels (t-4 à t+5) pour chaque outcome,
# avec t=-1 comme période de référence. Graphiques des effets dynamiques
# pour le groupe Half et Quarter Benefits.

df <- df %>%
  mutate(
    t_es = year - 2015)

t_min <- min(df$t_es, na.rm = TRUE)
t_max <- max(df$t_es, na.rm = TRUE)

df <- df %>%
  mutate(
    t_es = ifelse(!is.na(t_es) & t_es < t_min, t_min, t_es),
    t_es = ifelse(!is.na(t_es) & t_es > t_max, t_max, t_es)
  )

levels_es <- sort(unique(df$t_es[!is.na(df$t_es)]))

df <- df %>%
  mutate(
    t_es_2 = match(t_es, levels_es)
  )

ref_level <- match(-1, levels_es)
stopifnot(!is.na(ref_level))


# Regressions
fit_es_set <- function(data, treat_var, outcomes, ref_level) {
  
  setNames(lapply(outcomes, function(y) {
    fm1 <- as.formula(paste0(
      y, " ~ i(t_es_2, ref =", ref_level, ") +",
      treat_var, " + i(t_es_2, ", treat_var, ", ref = ", ref_level, ") + ",
      "age + age2 | indiv_id"
    ))
    
    feols(fm1, data = data, cluster ~indiv_id)
  }), outcomes)
}

es_half <- fit_es_set(df, "treat_half", outcomes_i_did, ref_level)
es_qtr <- fit_es_set(df, "treat_quarter", outcomes_i_did, ref_level)
es_models <- list(half = es_half, quarter = es_qtr)


extract_es <- function(model, treat_var, ref_level) {
  
  b <- coef(model)
  ci <- confint(model)
  
  nms <- names(b)
  
  # on garde uniquement les intéractions
  keep <- str_detect(nms,"^t_es_2::") & str_detect(nms, paste0(":", treat_var, "$"))
  term_names <- nms[keep]
  
  out <- tibble(
    term = term_names,
    estimate = unname(b[term_names]),
    conf.low = unname(ci[term_names, 1]),
    conf.high = unname(ci[term_names, 2]),
    t_es_2 = as.integer(str_match(term_names, "^t_es_2::(-?\\d+):")[, 2])
  ) %>%
    filter(!is.na(t_es_2)) %>%
    select(t_es_2, estimate, conf.low, conf.high) %>%
    arrange(t_es_2)
  
  out <- bind_rows(
    out,
    tibble(t_es_2 = ref_level, estimate = 0, conf.low = 0, conf.high = 0)
  ) %>%
    distinct(t_es_2, .keep_all = TRUE) %>%
    arrange(t_es_2)
  
  out
  
}


plot_es <- function(model_half, model_quarter,
                    y_name = "outcome",
                    levels_es,
                    ref_t = -1,
                    ref_level) {
  
  grid_es <- tibble(t_es_2 = seq_along(levels_es), t_es = levels_es)
  
  half_tbl <- extract_es(model_half, "treat_half", ref_level = ref_level) %>%
    rename(b_half = estimate, low_half = conf.low, high_half = conf.high)
  
  quarter_tbl <- extract_es(model_quarter, "treat_quarter", ref_level = ref_level) %>%
    rename(b_quarter = estimate, low_quarter = conf.low, high_quarter = conf.high)
  
  plot_df <- grid_es %>%
    left_join(half_tbl, by = "t_es_2") %>%
    left_join(quarter_tbl, by = "t_es_2") %>%
    arrange(t_es)
  
  p <- ggplot(plot_df, aes(x = t_es)) + 
    geom_hline(yintercept = 0, linetype = "dotted") +
    geom_vline(xintercept = ref_t, linetype = "dashed") +
    
    #Quarter (solid)
    geom_errorbar(aes(ymin = low_quarter, ymax = high_quarter), width = 0.15) +
    geom_line(aes(y = b_quarter)) +
    geom_point(aes(y = b_quarter)) +
    
    #Half (dashed)
    geom_errorbar(aes(ymin = low_half, ymax = high_half), width = 0.15, linetype = "dashed") +
    geom_line(aes(y = b_half), linetype = "dashed") +
    geom_point(aes(y = b_half)) +
    
    scale_x_continuous(breaks = levels_es) + 
    labs(
      x = "Event time (years)",
      y = paste0(y_name, " (relative to t = ", ref_t, ")"),
      title = y_name
    )
  list(data = plot_df, plot = p)
}



p_employed <- plot_es(es_half[["employed"]], 
                      es_qtr[["employed"]],
                      y_name = "Employed",
                      levels_es = levels_es,
                      ref_t = -1,
                      ref_level = ref_level)$plot


p_weekly_hours <- plot_es(es_half[["weekly_hours_52"]], 
                          es_qtr[["weekly_hours_52"]],
                          y_name = "Weekly Hours Worked",
                          levels_es = levels_es,
                          ref_t = -1,
                          ref_level = ref_level)$plot


p_fulltime <- plot_es(es_half[["full_time"]], 
                      es_qtr[["full_time"]],
                      y_name = "Full Time",
                      levels_es = levels_es,
                      ref_t = -1,
                      ref_level = ref_level)$plot



p_number_hours_worked <- plot_es(es_half[["yearly_hours_worked"]], 
                                 es_qtr[["yearly_hours_worked"]],
                                 y_name = "Hours Worked per year",
                                 levels_es = levels_es,
                                 ref_t = -1,
                                 ref_level = ref_level)$plot


p_labor_income <- plot_es(es_half[["annual_labor_income"]], 
                          es_qtr[["annual_labor_income"]],
                          y_name = "Labor income",
                          levels_es = levels_es,
                          ref_t = -1,
                          ref_level = ref_level)$plot

# ---------------------------------------------------------------------------- #
#### B.3.1) Graphiques ----
p_employed
p_weekly_hours
p_fulltime
p_number_hours_worked
p_labor_income



# ============================================================================ #
# == B.4) Étude d'événement fixe =========================================== #
# ============================================================================ #
### B.4) Étude d'événement fixe ----
# Même spécification que B.3 mais avec le groupe de traitement fixé
# (treat_half_fixed, treat_quarter_fixed).

df_fixed <- df_fixed %>%
  mutate(
    t_es = year - 2015)

t_min <- min(df_fixed$t_es, na.rm = TRUE)
t_max <- max(df_fixed$t_es, na.rm = TRUE)

df_fixed <- df_fixed %>%
  mutate(
    t_es = ifelse(!is.na(t_es) & t_es < t_min, t_min, t_es),
    t_es = ifelse(!is.na(t_es) & t_es > t_max, t_max, t_es)
  )

levels_es <- sort(unique(df_fixed$t_es[!is.na(df_fixed$t_es)]))

df_fixed <- df_fixed %>%
  mutate(
    t_es_2 = match(t_es, levels_es)
  )

ref_level <- match(-1, levels_es)
stopifnot(!is.na(ref_level))


es_half_fixed <- fit_es_set(df_fixed, "treat_half_fixed", outcomes_i_did, ref_level)
es_qtr_fixed <- fit_es_set(df_fixed, "treat_quarter_fixed", outcomes_i_did, ref_level)
es_models_fixed <- list(half = es_half_fixed, quarter = es_qtr_fixed)


plot_es_fixed <- function(model_half, model_quarter,
                    y_name = "outcome",
                    levels_es,
                    ref_t = -1,
                    ref_level) {
  
  grid_es <- tibble(t_es_2 = seq_along(levels_es), t_es = levels_es)
  
  half_tbl <- extract_es(model_half, "treat_half_fixed", ref_level = ref_level) %>%
    rename(b_half = estimate, low_half = conf.low, high_half = conf.high)
  
  quarter_tbl <- extract_es(model_quarter, "treat_quarter_fixed", ref_level = ref_level) %>%
    rename(b_quarter = estimate, low_quarter = conf.low, high_quarter = conf.high)
  
  plot_df <- grid_es %>%
    left_join(half_tbl, by = "t_es_2") %>%
    left_join(quarter_tbl, by = "t_es_2") %>%
    arrange(t_es)
  
  p <- ggplot(plot_df, aes(x = t_es)) + 
    geom_hline(yintercept = 0, linetype = "dotted") +
    geom_vline(xintercept = ref_t, linetype = "dashed") +
    
    #Quarter (solid)
    geom_errorbar(aes(ymin = low_quarter, ymax = high_quarter), width = 0.15) +
    geom_line(aes(y = b_quarter)) +
    geom_point(aes(y = b_quarter)) +
    
    #Half (dashed)
    geom_errorbar(aes(ymin = low_half, ymax = high_half), width = 0.15, linetype = "dashed") +
    geom_line(aes(y = b_half), linetype = "dashed") +
    geom_point(aes(y = b_half)) +
    
    scale_x_continuous(breaks = levels_es) + 
    labs(
      x = "Event time (years)",
      y = paste0(y_name, " (relative to t = ", ref_t, ")"),
      title = y_name
    )
  list(data = plot_df, plot = p)
}



p_employed_fixed <- plot_es_fixed(es_half_fixed[["employed"]], 
                      es_qtr_fixed[["employed"]],
                      y_name = "Employed /fixed",
                      levels_es = levels_es,
                      ref_t = -1,
                      ref_level = ref_level)$plot


p_weekly_hours_fixed <- plot_es_fixed(es_half_fixed[["weekly_hours_52"]], 
                          es_qtr_fixed[["weekly_hours_52"]],
                          y_name = "Weekly Hours Worked /fixed",
                          levels_es = levels_es,
                          ref_t = -1,
                          ref_level = ref_level)$plot


p_fulltime_fixed <- plot_es_fixed(es_half_fixed[["full_time"]], 
                      es_qtr_fixed[["full_time"]],
                      y_name = "Full Time /fixed",
                      levels_es = levels_es,
                      ref_t = -1,
                      ref_level = ref_level)$plot

p_days_worked_fixed <- plot_es_fixed(es_half_fixed[["DP"]], 
                         es_qtr_fixed[["DP"]],
                         y_name = "Days Worked /fixed",
                         levels_es = levels_es,
                         ref_t = -1,
                         ref_level = ref_level)$plot


p_number_hours_worked_fixed <- plot_es_fixed(es_half_fixed[["NBHEUR_clean"]], 
                                 es_qtr_fixed[["NBHEUR_clean"]],
                                 y_name = "Hours Worked per year /fixed",
                                 levels_es = levels_es,
                                 ref_t = -1,
                                 ref_level = ref_level)$plot



# ---------------------------------------------------------------------------- #
#### B.4.1) Graphiques ----

p_employed_fixed
p_weekly_hours_fixed
p_fulltime_fixed
p_days_worked_fixed
p_number_hours_worked_fixed

# ============================================================================ #
# == Annexe A) Diagnostic double comptage des enfants ====================== #
# ============================================================================ #
## Annexe A) Diagnostic double comptage des enfants ----
# Vérification que les enfants ne sont pas comptés deux fois lorsque deux foyers
# fiscaux au sein d'un même logement déclarent les mêmes enfants.
# Résultat : ~2 % des logements concernés, corrigé en comptant au niveau logement.

# This section investigates whether children are being double-counted when two
# fiscal foyers within the same logement each declare the same children.
# Result: ~2% of logements have 2 foyers declaring children. For a subset,
# the count halves the following year — consistent with a one-time double declaration
# rather than a persistent data issue. This motivated counting children at
# logement level (hh_children_log) rather than summing across foyers.

dbExecute(con, "
          CREATE OR REPLACE TABLE hh_children AS
          WITH ranked AS (
          SELECT *,
          MAX(ORDREFIP) OVER (
          PARTITION BY ID_FISC_FOY_DIFF, AN_FISC
          ) AS max_ordrefip
          FROM panel_individual
          WHERE ID_FISC_LOG_DIFF IS NOT NULL
          )
          SELECT
          ID_FISC_FOY_DIFF,
          ID_FISC_LOG_DIFF,
          AN_FISC,
          SUM(CASE WHEN role_fisc = 'personne_a_charge'
          AND age BETWEEN 0 AND 19 THEN 1 ELSE 0 END) AS children
          FROM ranked
          WHERE ORDREFIP = max_ordrefip
          GROUP BY ID_FISC_FOY_DIFF, ID_FISC_LOG_DIFF, AN_FISC
          ") 

# ============================================================================ #
# == A.1) Double comptage des enfants ====================================== #
# ============================================================================ #
### A.1) Double comptage des enfants ----
# Contrôles détaillés sur les logements avec plusieurs foyers déclarant des enfants.

# Check 1:Number of foyers with a child per ménage: this should be between 0 and 1 most of the cases as we excluded ménages complexes
dbGetQuery(con, "
           SELECT
           n_foys_with_children,
           COUNT(*) AS n_logements,
           ROUND(100.0 * COUNT(*) / SUM(COUNT(*)) OVER (), 2) AS pct
           FROM (
           SELECT
           h.ID_FISC_LOG_DIFF,
           h.AN_FISC,
           SUM(CASE WHEN children > 0 THEN 1 ELSE 0 END) AS n_foys_with_children
           FROM hh_children h
           INNER JOIN rev_clean r
           ON h.ID_FISC_LOG_DIFF = r.ID_FISC_LOG_DIFF
           AND h.AN_FISC = r.AN_FISC
           GROUP BY h.ID_FISC_LOG_DIFF, h.AN_FISC
           )
           GROUP BY n_foys_with_children
           ORDER BY n_foys_with_children
           ")
# Comment -> on a un 2% des ménages où 2 foyers ont au moins un enfant déclaré


# Faire une table avec ces logements là
dbExecute(con, "
          CREATE OR REPLACE TABLE two_foyers_with_children AS 
          SELECT
          ID_FISC_LOG_DIFF,
          AN_FISC,
          COUNT(*) AS n_foy_with_children
          FROM hh_children
          WHERE children >= 1
          GROUP BY ID_FISC_LOG_DIFF, AN_FISC
          HAVING COUNT(*) >= 2
          ")

# Créer data set avec ces logements
logements_2_foyers_with_children <- dbGetQuery(con, "
           SELECT
           p.ID_FISC_LOG_DIFF,
           p.AN_FISC,
           p.ID_FISC_FOY_DIFF,
           p.ID_DIFF,
           p.role_fisc,
           p.age,
           p.SEXE,
           p.LIEN_FAMILIAL,
           p.T_CHARGE,
           p.CIDECI,
           p.TYPE_FISC,
           p.ORDREFIP,
           r.TYPMEN_clean,
           r.NBFOYM,
           r.NBPERSM
           FROM panel_individual p
           INNER JOIN (
           SELECT ID_FISC_LOG_DIFF, AN_FISC
           FROM two_foyers_with_children
           ) m
           ON p.ID_FISC_LOG_DIFF = m.ID_FISC_LOG_DIFF
           AND p.AN_FISC = m.AN_FISC
           INNER JOIN rev_clean r
           ON p.ID_FISC_LOG_DIFF = r.ID_FISC_LOG_DIFF
           AND p.AN_FISC = r.AN_FISC
           ORDER BY p.ID_FISC_LOG_DIFF, p.AN_FISC, p.ID_FISC_FOY_DIFF, p.role_fisc
           ")

# Logements qui ont deux foyers distincts une année donnée, avec chaque foyer déclarant des enfants avec le meme age
potential_dups <- dbGetQuery(con, "
                             WITH children_per_foy AS (
                             SELECT
                             ID_FISC_LOG_DIFF,
                             AN_FISC,
                             ID_FISC_FOY_DIFF,
                             SUM(age) AS sum_age_children,
                             COUNT(*) AS n_children
                             FROM panel_individual
                             WHERE
                             role_fisc = 'personne_a_charge'
                             AND age BETWEEN 0 AND 19
                             GROUP BY ID_FISC_LOG_DIFF, AN_FISC, ID_FISC_FOY_DIFF
                             ),
                             
                             suspect_logs AS (
                             SELECT DISTINCT
                             ID_FISC_LOG_DIFF
                             FROM children_per_foy
                             GROUP BY ID_FISC_LOG_DIFF, AN_FISC
                             HAVING
                             COUNT(DISTINCT sum_age_children) = 1
                             AND COUNT(DISTINCT n_children) = 1
                             AND COUNT(*) >= 2
                             )
                             
                             SELECT
                             p.ID_FISC_LOG_DIFF,
                             p.AN_FISC,
                             p.ID_FISC_FOY_DIFF,
                             p.ID_DIFF,
                             p.role_fisc,
                             p.age,
                             p.SEXE,
                             p.LIEN_FAMILIAL,
                             p.T_CHARGE,
                             p.CIDECI,
                             p.TYPE_FISC,
                             p.ORDREFIP,
                             r.TYPMEN_clean,
                             r.NBFOYM,
                             r.NBPERSM
                             FROM panel_individual p
                             INNER JOIN suspect_logs s
                             ON p.ID_FISC_LOG_DIFF = s.ID_FISC_LOG_DIFF
                             INNER JOIN rev_clean r
                             ON p.ID_FISC_LOG_DIFF = r.ID_FISC_LOG_DIFF
                             AND p.AN_FISC = r.AN_FISC
                             ORDER BY p.ID_FISC_LOG_DIFF, p.AN_FISC, p.ID_FISC_FOY_DIFF, p.role_fisc
                             ")


# Nombre de logements qui voient leur comptage total d'enfants divisé par deux
doublons_conf <- dbGetQuery(con, "
                             WITH children_per_foy AS (
                             SELECT
                             ID_FISC_LOG_DIFF,
                             AN_FISC,
                             ID_FISC_FOY_DIFF,
                             SUM(age) AS sum_age_children,
                             COUNT(*) AS n_children
                             FROM panel_individual
                             WHERE
                             role_fisc = 'personne_a_charge'
                             AND age BETWEEN 0 AND 19
                             GROUP BY ID_FISC_LOG_DIFF, AN_FISC, ID_FISC_FOY_DIFF
                             ),
                             
                             children_per_log AS (
                             SELECT
                             ID_FISC_LOG_DIFF,
                             AN_FISC,
                             SUM(n_children) AS n_children_total,
                             COUNT(*) AS n_foyers_with_children
                             FROM children_per_foy
                             GROUP BY ID_FISC_LOG_DIFF, AN_FISC
                             ),
                             
                             suspect_years AS (
                             SELECT
                             c.ID_FISC_LOG_DIFF,
                             c.AN_FISC,
                             c.n_children_total,
                             c.n_foyers_with_children
                             FROM children_per_log c
                             INNER JOIN (
                             SELECT ID_FISC_LOG_DIFF, AN_FISC
                             FROM children_per_foy
                             GROUP BY ID_FISC_LOG_DIFF, AN_FISC
                             HAVING
                             COUNT(DISTINCT sum_age_children) = 1
                             AND COUNT(DISTINCT n_children) = 1
                             AND COUNT(*) >= 2
                             ) d
                             ON c.ID_FISC_LOG_DIFF = d.ID_FISC_LOG_DIFF
                             AND c.AN_FISC = d.AN_FISC
                             ),
                             
                             with_next_year AS (
                             SELECT
                             s.ID_FISC_LOG_DIFF,
                             s.AN_FISC,
                             s.n_children_total AS n_children_t,
                             s.n_foyers_with_children AS n_foyers_t,
                             l.n_children_total AS n_children_t1,
                             l.n_foyers_with_children AS n_foyers_t1,
                             CASE 
                             WHEN l.n_children_total = s.n_children_total / 2 THEN 1 ELSE 0
                             END AS halved_next_year
                             FROM suspect_years s
                             LEFT JOIN children_per_log l
                             ON s.ID_FISC_LOG_DIFF = l.ID_FISC_LOG_DIFF
                             AND l.AN_FISC = s.AN_FISC + 1
                             ),
                             
                             per_household AS (
                             SELECT
                             ID_FISC_LOG_DIFF,
                             MAX(halved_next_year) AS ever_halved
                             FROM with_next_year
                             GROUP BY ID_FISC_LOG_DIFF
                             )
                             
                             SELECT
                             COUNT(*) AS n_suspect_logements,
                             SUM(ever_halved) AS n_halved,
                             ROUND(100.0 * SUM(ever_halved) / COUNT(*), 1) AS pct_halved
                             FROM per_household
                             ")
