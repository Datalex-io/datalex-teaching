# Phase 1.2 — Staging → Data Warehouse (Correction)

Ce dépôt contient les **éléments de correction** pour la **Phase 1.2** du cours *Modern Data Stack*.

Cette phase correspond au passage **du staging vers le Data Warehouse**, entièrement réalisé en **SQL**, dans PostgreSQL, sans outil externe.

---

## 🎯 Objectifs de la Phase 1.2

À l’issue de cette phase, les apprenants doivent être capables de :

- Comprendre la différence entre **staging** et **Data Warehouse**
- Mettre en place une **architecture en étoile**
- Implémenter des **dimensions et des tables de faits**
- Gérer la **qualité des données** (rejects, doublons, clés invalides)
- Implémenter des **SCD (Slowly Changing Dimensions)**
- Centraliser la logique métier dans des **procédures stockées**

---

## 🧩 Contexte pédagogique

Les données issues de la plateforme SaaS ont été chargées dans le **staging PostgreSQL** via des exports CSV.

La mission de cette phase est de :
- fiabiliser les données,
- les transformer,
- les historiser si nécessaire,
- et les charger dans un **Data Warehouse analytique**.

Aucun outil externe n’est utilisé ici : **PostgreSQL est suffisant**.

---

## 📁 Structure du dépôt

```text
.
├── 00_extensions_and_schemas.sql
├── 01_dq_tables.sql
├── 02_dw_tables.sql
├── 03_seed_dim_feature.sql
├── 04_sp_build_dim_date.sql
├── 05_sp_load_staging_to_dw.sql
└── 06_run_day1_day2.sql
```

---

## 📄 Description des fichiers

### `00_extensions_and_schemas.sql`

- Active les extensions PostgreSQL nécessaires
- Crée les schémas logiques :
  - `staging`
  - `dw`
  - `dq`

Ce script est exécuté **une seule fois**.

---

### `01_dq_tables.sql`

- Crée les tables de **Data Quality**
- Centralise les rejets :
  - lignes invalides
  - erreurs de clés
  - doublons
- Permet l’audit et la traçabilité

Toutes les phases suivantes s’appuient sur ces tables.

---

### `02_dw_tables.sql`

- Crée les tables du **Data Warehouse**
- Modèle en étoile :
  - dimensions (`dim_tenant`, `dim_user`, `dim_feature`, `dim_date`)
  - faits (`fact_feature_usage`, etc.)
- Utilisation de **surrogate keys** (`BIGINT`)

---

### `03_seed_dim_feature.sql`

- Alimente la dimension **référentielle** `dim_feature`
- Les features sont **connues à l’avance**
- Toute divergence côté staging est considérée comme une erreur de données

Ce script simule un **référentiel métier stable**.

---

### `04_sp_build_dim_date.sql`

- Génère automatiquement la **dimension date**
- Une ligne par jour
- Clé : `date_id` (entier `YYYYMMDD`)
- Dimension indispensable pour toute analyse temporelle

Script exécuté **avant le chargement des faits**.

---

### `05_sp_load_staging_to_dw.sql`

C’est le **cœur de la Phase 1.2**.

Cette procédure :
- charge les dimensions depuis le staging
- applique les règles de Data Quality
- implémente les SCD :
  - SCD1 pour `tenant`
  - SCD2 pour `user`
- charge les tables de faits
- rejette les données invalides dans `dq.rejected_rows`

Toute la logique métier est centralisée ici.

---

### `06_run_day1_day2.sql`

- Exécute le pipeline **jour par jour** (le staging doit être chargé pour le jour demandé avant chaque `CALL`)
- Permet de tester :
  - les SCD
  - l’idempotence
  - la gestion des doublons
- Représente des exécutions batch successives

Très utile pour la compréhension du cycle de vie des données.

---

## ⚠️ Points techniques importants

### 1. Séparation staging / warehouse

- `staging` = données brutes / techniques
- `dw` = données fiables / analytiques
- aucune logique métier dans le staging

---

### 2. Surrogate keys

- Toutes les dimensions utilisent des `*_sk` (`date_id` pour la date)
- La table de faits référence les dimensions **uniquement par leurs SK**
- `usage_id` reste dans le fait comme **dimension dégénérée** : c'est l'identifiant de l'événement, il sert de clé d'upsert
- La première version SCD2 d'un user démarre au `1900-01-01` : un événement arrivé en retard retrouve quand même son user

---

### 3. Data Quality centralisée

- Les rejets ne bloquent pas le pipeline
- Ils sont tracés et auditables
- Une table générique est utilisée (`dq.rejected_rows`)

---

## ✅ Ordre d’exécution (Correction)

1. `00_extensions_and_schemas.sql`
2. `01_dq_tables.sql`
3. `02_dw_tables.sql`
4. `03_seed_dim_feature.sql`
5. `04_sp_build_dim_date.sql`
6. `05_sp_load_staging_to_dw.sql`
7. `06_run_day1_day2.sql`

---

## ▶️ Dérouler les trois jours

Les scripts `00` à `05` s'exécutent une fois, dans l'ordre. Ensuite, pour chaque jour :

1. charger le staging avec le script de la phase 1.1 (`BATCH_DATE=2025-01-01`, puis `2025-01-02`, puis `2025-01-03`) ;
2. appeler la procédure pour le même jour : `CALL dw.sp_load_staging_to_dw('2025-01-01');`

`CALL dw.sp_seed_dim_feature();` s'exécute une fois avant le premier chargement (il peut être rejoué sans risque).

### Résultats attendus

| Après | `dim_tenant` | `dim_user` (versions / courantes) | `dim_date` | `fact_feature_usage` | Rejets du run |
|---|---|---|---|---|---|
| Jour 1 | 12 | 138 / 138 | 1 | 2186 | 25 |
| Jour 2 | 13 | 144 / 140 | 2 | 2984 | 29 |
| Jour 3 | 13 | 147 / 141 | 3 | 3782 | 33 |

`dim_feature` : 18 lignes. Faits par jour après le jour 3 : 2187 / 798 / 797 (utilisateurs actifs : 91 / 94 / 91).

SCD2 : après le jour 3, 5 users ont un historique, dont un avec 3 versions.
`Tenant_03` passe de `pro` à `enterprise` au jour 2 sans historique (SCD1).

Rejouer un jour déjà chargé ne change aucun de ces chiffres : seules les tables `dq.*` reçoivent un nouveau run.
La procédure relit tout le staging à chaque appel : les rejets des jours précédents sont donc recomptés dans chaque run.

---

## 🛠️ Dépannage

| Message | Cause et correction |
|---|---|
| `procedure dw.sp_seed_dim_feature() does not exist` | Le script `03` n'a pas été exécuté |
| `relation "staging.user" does not exist` | La phase 1.1 n'est pas en place : voir son README |
| 0 ligne dans `fact_feature_usage` | Le staging est vide : charger le jour avec le script de la phase 1.1 |
| Le jour 2 ne crée aucune nouvelle version dans `dim_user` | Le staging contient encore le jour 1 : relancer le chargement avec `BATCH_DATE=2025-01-02` |
| `dq.etl_run` ne contient pas de ligne `failed` après une erreur | Normal : une erreur annule toute la transaction, y compris la ligne du run. L'échec est tracé par l'orchestrateur (chapitre Kestra) |

---

## 🧠 Points clés à retenir

- Le Data Warehouse est une **couche logique**
- Le SQL reste central dans une Modern Data Stack
- La qualité des données est un **premier‑class citizen**
- Les SCD sont des patterns essentiels