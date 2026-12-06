"""Eurovision voting-bias pipeline (DuckDB, reads/writes Onyxia S3).

Steps
  1. ingest   : read the raw CSV straight from S3 (no local copy)
  2. quality  : detect, count and fix data-quality problems -> votes_clean.parquet + quality_report.json
  3. analyse  : compute the "excess points" each voter gives each recipient
                -> pair_bias_1975_2022.parquet, pair_bias_jury_vs_televote_2016_2022.parquet,
                   summary_jury_vs_televote.json

Usage:  python src/pipeline.py            (DATA_ROOT defaults to s3://<namespace bucket>/eurovision)
        DATA_ROOT=./data python src/pipeline.py   (local run)
"""
import json
import time

import numpy as np

import config as C

T0 = time.perf_counter()


def log(msg):
    print(f"[{time.perf_counter() - T0:7.2f}s] {msg}", flush=True)


def scalar(con, sql, params=None):
    return con.execute(sql, params or []).fetchone()[0]


# --------------------------------------------------------------------------- 1. ingest
def ingest(con):
    log(f"reading raw votes from {C.RAW_VOTES}")
    con.execute(
        f"""
        CREATE OR REPLACE TABLE raw_votes AS
        SELECT * FROM read_csv('{C.RAW_VOTES}', header=true, nullstr='NA',
            columns={{'year':'INTEGER','semi_final':'VARCHAR','edition':'VARCHAR',
                      'jury_or_televoting':'VARCHAR','from_country':'VARCHAR',
                      'to_country':'VARCHAR','points':'INTEGER','duplicate':'VARCHAR'}})
        """
    )
    n = scalar(con, "SELECT count(*) FROM raw_votes")
    log(f"raw rows: {n}")
    return n


# --------------------------------------------------------------------------- 2. quality
def quality(con, n_raw):
    q = {"raw_rows": n_raw, "issues": []}

    def issue(code, description, rows, action, example=None):
        q["issues"].append(
            {"code": code, "description": description, "rows_affected": int(rows),
             "action": action, "example": example}
        )
        log(f"  {code}: {rows} rows - {description}")

    # Q0 schema / domain checks ------------------------------------------------------
    nulls = scalar(con, "SELECT count(*) FROM raw_votes WHERE year IS NULL OR from_country IS NULL "
                        "OR to_country IS NULL OR points IS NULL")
    bad_pts = scalar(con, "SELECT count(*) FROM raw_votes WHERE points NOT IN (0,1,2,3,4,5,6,7,8,10,12)")
    issue("Q0_nulls_or_bad_points", "NULL key fields or points outside {0..8,10,12}",
          nulls + bad_pts, "checked only (0 expected)")

    # Q1 self votes -------------------------------------------------------------------
    self_votes = scalar(con, "SELECT count(*) FROM raw_votes WHERE from_country = to_country")
    flag_mismatch = scalar(con, "SELECT count(*) FROM raw_votes WHERE (from_country = to_country) "
                                "<> (coalesce(duplicate,'') = 'x')")
    ex = con.execute("SELECT edition, from_country, to_country, points FROM raw_votes "
                     "WHERE from_country = to_country LIMIT 1").fetchone()
    issue("Q1_self_votes", f"country 'voting for itself' (always 0 pts); flag column disagrees on "
          f"{flag_mismatch} rows", self_votes, "rows removed", str(ex))

    # Q2 country name variants ----------------------------------------------------------
    aliases = list(C.COUNTRY_ALIASES)
    in_list = ",".join(f"'{a}'" for a in aliases)
    n_alias = scalar(con, f"SELECT count(*) FROM raw_votes WHERE from_country IN ({in_list}) "
                          f"OR to_country IN ({in_list})")
    case = "CASE " + " ".join(f"WHEN {{c}} = '{a}' THEN '{b}'" for a, b in C.COUNTRY_ALIASES.items()) \
           + " ELSE {c} END"
    issue("Q2_country_aliases", "same country spelled differently over time: "
          + ", ".join(f"{a} -> {b}" for a, b in C.COUNTRY_ALIASES.items()),
          n_alias, "names harmonised")

    con.execute(
        f"""
        CREATE OR REPLACE TABLE v AS
        SELECT year, semi_final, edition, jury_or_televoting AS jt,
               {case.format(c='from_country')} AS from_country,
               {case.format(c='to_country')}   AS to_country,
               points
        FROM raw_votes WHERE from_country <> to_country
        """
    )

    # Q3 conflicting duplicate keys -----------------------------------------------------
    dup_rows = scalar(con, """SELECT count(*) FROM (SELECT count(*) OVER
        (PARTITION BY edition, jt, from_country, to_country) c FROM v) WHERE c > 1""")
    ex = con.execute("""SELECT edition, jt, from_country, to_country, list(points) FROM v
        GROUP BY ALL HAVING count(*) > 1 LIMIT 1""").fetchone()
    issue("Q3_conflicting_duplicates", "same ballot line present twice with different points "
          "(a 0 placeholder + the real score)", dup_rows,
          "kept the non-zero score (ballot then has exactly one 12 and sums to 58)", str(ex))
    con.execute("""CREATE OR REPLACE TABLE v AS SELECT year, semi_final, edition, jt, from_country,
                   to_country, max(points) AS points FROM v GROUP BY ALL""")

    # Q4 empty ballots ------------------------------------------------------------------
    con.execute("""CREATE OR REPLACE TABLE ballots AS SELECT edition, jt, from_country,
                   sum(points) s, count(*) FILTER (WHERE points = 12) n12,
                   count(*) FILTER (WHERE points > 0) npos, count(*) n
                   FROM v GROUP BY ALL""")
    empty = con.execute("SELECT count(*), coalesce(sum(n),0) FROM ballots WHERE s = 0").fetchone()
    ex = con.execute("SELECT string_agg(edition || ' ' || jt || ' ' || from_country, '; ') "
                     "FROM ballots WHERE s = 0").fetchone()[0]
    issue("Q4_empty_ballots", f"{empty[0]} ballots where the voter gives 0 to everybody "
          "(missing data, a real ballot always distributes 58 points)", empty[1],
          "rows removed (would drag the expected score down)", ex)
    con.execute("""DELETE FROM v WHERE (edition, jt, from_country) IN
                   (SELECT (edition, jt, from_country) FROM ballots WHERE s = 0)""")

    # Q5 ballot rule check after cleaning ----------------------------------------------
    con.execute("""CREATE OR REPLACE TABLE ballots AS SELECT edition, jt, from_country,
                   sum(points) s, count(*) FILTER (WHERE points = 12) n12,
                   count(*) FILTER (WHERE points > 0) npos FROM v GROUP BY ALL""")
    bad = scalar(con, "SELECT count(*) FROM ballots WHERE s <> 58 OR n12 <> 1 OR npos <> 10")
    issue("Q5_invalid_ballots_after_cleaning",
          "ballots that do not sum to 58 / have not exactly one 12 and ten scoring songs",
          bad, "checked (0 expected)")

    # Q6 ambiguous jury label ------------------------------------------------------------
    relabel = scalar(con, "SELECT count(*) FROM v WHERE year < 2016")
    issue("Q6_ambiguous_label", "before 2016 the single published score is labelled 'J' although it "
          "comes from televote, jury or a 50/50 mix", relabel,
          "new column vote_kind = 'combined' before 2016, 'jury'/'televote' from 2016")
    con.execute("""CREATE OR REPLACE TABLE v AS SELECT *,
        CASE WHEN year < 2016 THEN 'combined' WHEN jt = 'J' THEN 'jury' ELSE 'televote' END AS vote_kind,
        CASE WHEN semi_final = 'f' THEN 'final' ELSE 'semi' END AS round
        FROM v""")

    q["clean_rows"] = int(scalar(con, "SELECT count(*) FROM v"))
    q["countries"] = int(scalar(con, "SELECT count(DISTINCT from_country) FROM v"))
    q["shows"] = int(scalar(con, "SELECT count(DISTINCT (edition, jt)) FROM v"))
    log(f"clean rows: {q['clean_rows']} ({q['countries']} countries, {q['shows']} shows)")
    con.execute(f"COPY v TO '{C.CLEAN_VOTES}' (FORMAT parquet)")
    C.write_text(C.QUALITY_REPORT, json.dumps(q, indent=2))
    log(f"wrote {C.CLEAN_VOTES} and {C.QUALITY_REPORT}")
    return q


# --------------------------------------------------------------------------- 3. analyse
EXCESS_SQL = """
-- expected score of a recipient in one show = mean of what all voters gave it in that show
CREATE OR REPLACE TABLE excess AS
SELECT *, points - avg(points) OVER (PARTITION BY edition, jt, to_country) AS excess
FROM v;
"""


def pair_bias(con, where, min_shows, by_kind):
    group = "vote_kind, " if by_kind else ""
    return con.execute(
        f"""
        SELECT {group} from_country, to_country,
               count(*)                         AS n_shows,
               round(avg(points), 3)            AS mean_points,
               round(avg(excess), 3)            AS bias,
               round(avg(excess) / (stddev_samp(excess) / sqrt(count(*))), 2) AS t_stat,
               count(*) FILTER (WHERE points = 12) AS n_twelve
        FROM excess WHERE {where}
        GROUP BY ALL HAVING count(*) >= {min_shows}
        ORDER BY bias DESC
        """
    ).df()


def analyse(con):
    con.execute(EXCESS_SQL)

    # (a) 1975-2022, all shows, all vote kinds
    alltime = pair_bias(con, "true", C.MIN_SHOWS_ALLTIME, by_kind=False)
    con.register("alltime_df", alltime)
    con.execute(f"COPY alltime_df TO '{C.PAIR_BIAS_ALLTIME}' (FORMAT parquet)")
    log(f"pairs kept 1975-2022: {len(alltime)} -> {C.PAIR_BIAS_ALLTIME}")
    print(alltime.head(10).to_string(index=False))

    # (b) 2016-2022: same pair measured by the jury and by the televote
    split = pair_bias(con, "year >= 2016", C.MIN_SHOWS_SPLIT, by_kind=True)
    wide = split.pivot_table(index=["from_country", "to_country"], columns="vote_kind",
                             values=["bias", "n_shows", "mean_points"]).dropna()
    wide.columns = [f"{a}_{b}" for a, b in wide.columns]
    wide = wide.reset_index()
    wide["bias_gap_tele_minus_jury"] = (wide["bias_televote"] - wide["bias_jury"]).round(3)
    con.register("split_df", wide)
    con.execute(f"COPY split_df TO '{C.PAIR_BIAS_SPLIT}' (FORMAT parquet)")
    log(f"pairs kept 2016-2022 (jury & televote): {len(wide)} -> {C.PAIR_BIAS_SPLIT}")

    summary = summarise(wide)
    C.write_text(C.SUMMARY, json.dumps(summary, indent=2))
    log(f"wrote {C.SUMMARY}")
    print(json.dumps(summary, indent=2))
    return alltime, wide, summary


def summarise(wide, n_boot=5000, seed=42):
    """Is favouritism stronger in televote than in jury votes?"""
    rng = np.random.default_rng(seed)
    bj, bt = wide["bias_jury"].to_numpy(), wide["bias_televote"].to_numpy()

    def stats(b):
        return {
            "sd_bias": round(float(np.std(b, ddof=1)), 3),
            "mean_abs_bias": round(float(np.mean(np.abs(b))), 3),
            "share_pairs_bias_gt_3pts": round(float(np.mean(b > 3)), 4),
            "n_pairs_bias_gt_3pts": int(np.sum(b > 3)),
        }

    # reciprocity: does A favour B when B favours A?
    key = dict(zip(zip(wide.from_country, wide.to_country), range(len(wide))))
    recip = [(i, key[(b, a)]) for (a, b), i in key.items() if (b, a) in key and a < b]
    ri, rj = np.array([r[0] for r in recip]), np.array([r[1] for r in recip])

    # paired bootstrap over pairs for the difference in mean |bias|
    diff = np.abs(bt) - np.abs(bj)
    boots = rng.choice(diff, size=(n_boot, len(diff)), replace=True).mean(axis=1)
    return {
        "n_pairs": int(len(wide)),
        "jury": stats(bj) | {"reciprocity_corr": round(float(np.corrcoef(bj[ri], bj[rj])[0, 1]), 3)},
        "televote": stats(bt) | {"reciprocity_corr": round(float(np.corrcoef(bt[ri], bt[rj])[0, 1]), 3)},
        "n_reciprocal_couples": int(len(recip)),
        "corr_jury_vs_televote_bias": round(float(np.corrcoef(bj, bt)[0, 1]), 3),
        "mean_abs_bias_diff_tele_minus_jury": round(float(diff.mean()), 3),
        "bootstrap_95ci": [round(float(np.quantile(boots, 0.025)), 3),
                           round(float(np.quantile(boots, 0.975)), 3)],
        "top10_televote": wide.nlargest(10, "bias_televote")[
            ["from_country", "to_country", "bias_televote", "bias_jury"]].to_dict("records"),
        "top10_jury": wide.nlargest(10, "bias_jury")[
            ["from_country", "to_country", "bias_jury", "bias_televote"]].to_dict("records"),
    }


def main():
    log(f"DATA_ROOT = {C.DATA_ROOT}")
    con = C.duckdb_connect()
    n = ingest(con)
    log("data-quality step")
    quality(con, n)
    log("analysis step")
    analyse(con)
    log("pipeline finished OK")


if __name__ == "__main__":
    main()
