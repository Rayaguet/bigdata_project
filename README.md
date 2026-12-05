# Eurovision: do countries vote for their friends? (Onyxia big-data pipeline)

**Authors:** GUETTAB Rayan · EL KHERCHI Adnane (Écosystème Big Data II, group Gr01)

**Prerequisites:** an account on the school's Onyxia platform (https://onyxia.adm.adaltas.cloud); a *Vscode-python* service (or *Vscode-pyspark* for the Spark benchmark) with **Kubernetes access = admin in namespace** enabled. Everything else (`kubectl`, `aws` or `mc`, S3 credentials, Python 3) is provided by the service; the personal bucket is created automatically if it does not exist yet; Python libraries are in `src/requirements.txt`.

**Dataset:** *Eurovision Song Contest votes 1975-2022 + contestants* (TidyTuesday 2022-05-17, sourced from eurovision.tv and data.world/datagraver) — https://github.com/rfordatascience/tidytuesday/tree/main/data/2022/2022-05-17 — license **CC0 1.0** — downloaded 2026-12-05 — `eurovision-votes.csv` 2 190 402 B (56 312 rows) + `eurovision.csv` 509 716 B (2 005 rows) = **2.70 MB**.

**Problem statement:** Each Eurovision voter ranks songs, so a country that systematically gives a neighbour more points than the rest of Europe does reveals a voting bias. We measure, for every (voter, recipient) pair, the average *excess points* compared with what the recipient got from all other voters in the same show (1975-2022). We then test whether this favouritism is stronger in the public **televote** than in the professional **jury** since the two were published separately (2016-2022).
