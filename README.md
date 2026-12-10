# Eurovision : les pays votent-ils pour leurs amis ? (pipeline big data sur Onyxia)

**Auteurs :** GUETTAB Rayan · EL KHERCHI Adnane (Écosystème Big Data II, groupe Gr01)

**Prérequis :** un compte sur la plateforme Onyxia de l'école (https://onyxia.adm.adaltas.cloud) ; un service *Vscode-python* (ou *Vscode-pyspark* pour le benchmark Spark) avec l'option **Kubernetes access = admin in namespace** activée. Tout le reste (`kubectl`, `aws` ou `mc`, identifiants S3, Python 3) est fourni par le service ; le bucket personnel est créé automatiquement s'il n'existe pas encore ; les bibliothèques Python sont listées dans `src/requirements.txt`.

**Jeu de données :** *Eurovision Song Contest votes 1975-2022 + contestants* (TidyTuesday du 2022-05-17, d'après eurovision.tv et data.world/datagraver) — https://github.com/rfordatascience/tidytuesday/tree/main/data/2022/2022-05-17 — licence **CC0 1.0** — téléchargé le 2026-12-05 — `eurovision-votes.csv` 2 190 402 o (56 312 lignes) + `eurovision.csv` 509 716 o (2 005 lignes) = **2,70 Mo**.

**Problématique :** Chaque pays votant classe les chansons des autres ; si un pays donne systématiquement à un voisin plus de points que ne le fait le reste de l'Europe, cela révèle un biais de vote. Pour chaque couple (pays votant, pays reçu), nous mesurons les *points en excès* en moyenne, par rapport à ce que le pays reçu a obtenu de tous les autres votants dans la même soirée (1975-2022). Nous testons ensuite si ce favoritisme est plus fort dans le **télévote** du public que dans le vote du **jury** professionnel, depuis que les deux sont publiés séparément (2016-2022).

**Chemins S3** (bucket = votre namespace Onyxia `user-<identifiant>` ; exécution de référence : `s3://user-r-guettab-ece/eurovision/` sur l'Onyxia de l'école) :
- raw : `s3://user-<identifiant>/eurovision/raw/` → `eurovision-votes.csv`, `eurovision.csv`, `DOWNLOAD_INFO.txt`
- processed : `s3://user-<identifiant>/eurovision/processed/` → `votes_clean.parquet`, `quality_report.json`, `pair_bias_1975_2022.parquet`, `pair_bias_jury_vs_televote_2016_2022.parquet`, `summary_jury_vs_televote.json`, `verification_report.json`, `benchmark.json`

**Reproduction** (dans le terminal du service VSCode) :
```bash
git clone https://github.com/Rayaguet/bigdata_project.git && cd bigdata_project
bash src/run_all.sh                 # téléchargement -> S3 raw -> pipeline (DuckDB) -> vérification, tout relu depuis S3
python src/benchmark.py             # mesures utilisées dans le rapport (ajouter --no-spark sans PySpark)
bash k8s/run_job.sh                 # même pipeline lancé comme Job Kubernetes dans votre namespace
(cd src && python test_quality.py)  # test automatique : chaque bulletin fait 58 points, un seul 12, dix pays notés, pas d'auto-vote
```
Pas à pas, au lieu de `run_all.sh` : `pip install -r src/requirements.txt` · `bash src/00_download_raw.sh data/raw` · `bash src/01_upload_raw_to_s3.sh data/raw` · `cd src && python pipeline.py && python verify.py`.
**Relancer après une erreur :** chaque étape écrase ses fichiers de sortie, il suffit donc de relancer l'étape qui a échoué (ou `bash src/run_all.sh` en entier) ; le Job se relance avec `bash k8s/run_job.sh` (il supprime le Job précédent). Pour travailler sur une copie locale plutôt que S3 : `DATA_ROOT=./data python src/pipeline.py`. Les captures d'exécution sont dans `evidence/`, le rapport dans `report/report.pdf`.
