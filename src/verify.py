"""Vérification indépendante des résultats du pipeline.

Ce qu'on vérifie :
  V1. le chiffre principal du rapport : le biais Chypre -> Grèce sur 1975-2022
      (points donnés par Chypre à la Grèce moins la moyenne reçue par la Grèce dans le même show),
      recalculé ici puis comparé à la valeur écrite par le pipeline dans
      processed/pair_bias_1975_2022.parquet (les deux valeurs doivent être égales) ;
  V2. le total de chaque chanson, reconstruit en additionnant les ~56 000 votes individuels,
      comparé aux totaux OFFICIELS de eurovision.csv (second fichier brut, publié séparément
      à partir du site eurovision.tv) : on compte les chansons qui retombent exactement
      et on liste les écarts (votes absents du fichier source).

Pourquoi c'est indépendant :
  - on n'utilise ni DuckDB ni aucune fonction de pipeline.py ;
  - on relit les CSV BRUTS avec le module csv de la bibliothèque standard et on refait
    les règles de nettoyage à la main (alias de pays, auto-votes retirés, doublons, bulletins vides) ;
  - V2 confronte nos données à une source extérieure (les totaux officiels), pas au pipeline lui-même.
  pandas sert seulement à LIRE le parquet produit par le pipeline pour la comparaison V1.

Usage : cd src && python verify.py   (même logique DATA_ROOT que le pipeline : S3 sur Onyxia)
"""
import csv
import json
from collections import defaultdict

import pandas as pd

import config as C

ALIASES = {"The Netherlands": "Netherlands", "F.Y.R. Macedonia": "North Macedonia",
           "Macedonia": "North Macedonia"}
canon = lambda c: ALIASES.get(c, c)  # noqa: E731


def read_votes():
    with C.open_text(C.RAW_VOTES) as f:
        rows = list(csv.DictReader(f))
    out = {}
    for r in rows:
        a, b = canon(r["from_country"]), canon(r["to_country"])
        if a == b:
            continue
        key = (r["edition"], r["jury_or_televoting"], a, b)
        out[key] = max(out.get(key, 0), int(r["points"]))  # duplicate rule: keep the real score
    # drop empty ballots
    ballot_sum = defaultdict(int)
    for (e, jt, a, _), p in out.items():
        ballot_sum[(e, jt, a)] += p
    return {k: p for k, p in out.items() if ballot_sum[k[:3]] > 0}, len(rows)


def v1_bias(votes, voter="Cyprus", recipient="Greece"):
    received = defaultdict(list)
    for (e, jt, a, b), p in votes.items():
        received[(e, jt, b)].append(p)
    excess = [p - sum(received[(e, jt, b)]) / len(received[(e, jt, b)])
              for (e, jt, a, b), p in votes.items() if a == voter and b == recipient]
    mine = sum(excess) / len(excess)
    df = pd.read_parquet(C.PAIR_BIAS_ALLTIME, storage_options=_so())
    theirs = float(df[(df.from_country == voter) & (df.to_country == recipient)].bias.iloc[0])
    return {"pair": f"{voter} -> {recipient}", "n_shows": len(excess),
            "pure_python": round(mine, 3), "pipeline": theirs,
            "match": abs(round(mine, 3) - theirs) < 1e-3}


SECTION = {"f": ("final", "grand-final"), "sf": ("semi-final",),
           "sf1": ("first-semi-final",), "sf2": ("second-semi-final",)}


def v2_totals(votes):
    rebuilt = defaultdict(int)
    for (e, jt, a, b), p in votes.items():
        year, code = int(e[:4]), e[4:]
        rebuilt[(year, code, b)] += p
    official = {}
    with C.open_text(C.RAW_CONTESTANTS) as f:
        for r in csv.DictReader(f):
            if r["total_points"] in ("", "NA"):
                continue
            official[(int(r["year"]), r["section"], canon(r["artist_country"]))] = int(r["total_points"])
    checked, mismatches = 0, []
    for (year, code, country), pts in rebuilt.items():
        off = next((official[(year, s, country)] for s in SECTION[code] if (year, s, country) in official), None)
        if off is None:
            continue
        checked += 1
        if off != pts:
            mismatches.append({"year": year, "show": code, "country": country,
                               "rebuilt_from_votes": pts, "official": off})
    gap_by_show = defaultdict(int)
    for m in mismatches:
        gap_by_show[f"{m['year']}{m['show']}"] += m["official"] - m["rebuilt_from_votes"]
    return {"songs_compared": checked, "exact_matches": checked - len(mismatches),
            "match_rate": round(1 - len(mismatches) / checked, 4),
            "mismatches_first_15": mismatches[:15], "n_mismatches": len(mismatches),
            "missing_points_by_show": dict(gap_by_show),
            "ukraine_2022_final": {"rebuilt": rebuilt[(2022, "f", "Ukraine")],
                                   "official": official.get((2022, "grand-final", "Ukraine"))}}


def _so():
    if C.is_s3():
        return {"client_kwargs": {"endpoint_url": f"https://{C.S3_ENDPOINT}"}}
    return None


def main():
    votes, n_raw = read_votes()
    report = {"raw_rows_read": n_raw, "rows_after_rules": len(votes),
              "V1_headline_bias": v1_bias(votes), "V2_totals_vs_official": v2_totals(votes)}
    print(json.dumps(report, indent=2, ensure_ascii=False))
    C.write_text(C.VERIFICATION, json.dumps(report, indent=2, ensure_ascii=False))
    print(f"written {C.VERIFICATION}")


if __name__ == "__main__":
    main()
