# Eurovision : existe-t-il un favoritisme entre pays dans les votes ?

Pipeline big data de bout en bout sur Onyxia : S3, DuckDB et Kubernetes.

**Auteurs :** GUETTAB Rayan · EL KHERCHI Adnane (Écosystème Big Data II, groupe Gr01)

## Prérequis

- Un compte sur l'Onyxia de l'école : https://onyxia.adm.adaltas.cloud
- Un service *Vscode-python* (ou *Vscode-pyspark* pour le benchmark Spark) avec l'option **Kubernetes access = admin in namespace**
- Tout le reste est fourni par le service : `kubectl`, `aws` ou `mc`, identifiants S3, Python 3. Le bucket personnel est créé automatiquement s'il n'existe pas ; les bibliothèques Python sont dans `src/requirements.txt`.

## Jeu de données

| | |
|---|---|
| Nom | *Eurovision Song Contest votes 1975-2022 + contestants* (TidyTuesday du 2022-05-17, d'après eurovision.tv et data.world/datagraver) |
| Source | https://github.com/rfordatascience/tidytuesday/tree/main/data/2022/2022-05-17 |
| Licence | CC0 1.0 |
| Téléchargé le | 2026-12-05 |
| Fichiers | `eurovision-votes.csv` : 2 190 402 o (56 312 lignes)<br>`eurovision.csv` : 509 716 o (2 005 lignes) |
| Taille totale | **2,70 Mo** |

## Problématique

Si un pays donne systématiquement à un autre plus de points que ne le fait le reste de l'Europe, cela révèle un biais de vote. Pour chaque couple (pays votant, pays reçu), nous mesurons les *points en excès* par rapport à ce que le pays reçu a obtenu des autres votants la même soirée (1975-2022). Nous testons ensuite si ce favoritisme est plus fort dans le **télévote** du public que dans le vote du **jury**, publiés séparément depuis 2016.

## Chemins S3

Bucket = votre namespace Onyxia `user-<identifiant>` (exécution de référence : `s3://user-r-guettab-ece/eurovision/`).

| Dossier | Contenu |
|---|---|
| `s3://user-<identifiant>/eurovision/raw/` | `eurovision-votes.csv`, `eurovision.csv`, `DOWNLOAD_INFO.txt` |
| `s3://user-<identifiant>/eurovision/processed/` | `votes_clean.parquet`, `quality_report.json`, `pair_bias_1975_2022.parquet`, `pair_bias_jury_vs_televote_2016_2022.parquet`, `summary_jury_vs_televote.json`, `verification_report.json`, `benchmark.json` |

Une copie du benchmark de référence est dans `evidence/benchmark_onyxia_2026-12-10.json`.

## Reproduction

Dans le terminal du service VSCode :

```bash
git clone https://github.com/Rayaguet/bigdata_project.git && cd bigdata_project
bash src/run_all.sh                 # téléchargement -> S3 raw -> pipeline (DuckDB) -> vérification
python src/benchmark.py             # mesures du rapport (ajouter --no-spark sans PySpark)
bash k8s/run_job.sh                 # le même pipeline lancé comme Job Kubernetes
(cd src && python test_quality.py)  # test : 58 points par bulletin, un seul 12, dix pays notés
```

Étape par étape, au lieu de `run_all.sh` :

```bash
pip install -r src/requirements.txt
bash src/00_download_raw.sh data/raw
bash src/01_upload_raw_to_s3.sh data/raw
cd src && python pipeline.py && python verify.py
```

**Relancer après une erreur :** chaque étape écrase ses fichiers de sortie, il suffit de relancer l'étape qui a échoué (ou `bash src/run_all.sh`). Le Job se relance avec `bash k8s/run_job.sh`, qui supprime l'ancien. Pour travailler en local plutôt que sur S3 : `DATA_ROOT=./data python src/pipeline.py`. Les captures d'exécution sont dans `evidence/`.
