# Eurovision : les pays votent-ils pour leurs amis ? (pipeline big data sur Onyxia)

**Auteurs :** GUETTAB Rayan · EL KHERCHI Adnane (Écosystème Big Data II, groupe Gr01)

**Prérequis :** un compte sur la plateforme Onyxia de l'école (https://onyxia.adm.adaltas.cloud) ; un service *Vscode-python* (ou *Vscode-pyspark* pour le benchmark Spark) avec l'option **Kubernetes access = admin in namespace** activée. Tout le reste (`kubectl`, `aws` ou `mc`, identifiants S3, Python 3) est fourni par le service ; le bucket personnel est créé automatiquement s'il n'existe pas encore ; les bibliothèques Python sont listées dans `src/requirements.txt`.

**Jeu de données :** *Eurovision Song Contest votes 1975-2022 + contestants* (TidyTuesday du 2022-05-17, d'après eurovision.tv et data.world/datagraver) — https://github.com/rfordatascience/tidytuesday/tree/main/data/2022/2022-05-17 — licence **CC0 1.0** — téléchargé le 2026-12-05 — `eurovision-votes.csv` 2 190 402 o (56 312 lignes) + `eurovision.csv` 509 716 o (2 005 lignes) = **2,70 Mo**.

**Problématique :** Chaque pays votant classe les chansons des autres ; si un pays donne systématiquement à un voisin plus de points que ne le fait le reste de l'Europe, cela révèle un biais de vote. Pour chaque couple (pays votant, pays reçu), nous mesurons les *points en excès* en moyenne, par rapport à ce que le pays reçu a obtenu de tous les autres votants dans la même soirée (1975-2022). Nous testons ensuite si ce favoritisme est plus fort dans le **télévote** du public que dans le vote du **jury** professionnel, depuis que les deux sont publiés séparément (2016-2022).
