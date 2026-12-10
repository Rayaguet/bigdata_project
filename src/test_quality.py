"""Automated data-quality test on the cleaned votes (votes_clean.parquet).

Eurovision rule: every ballot gives 1-8, 10 and 12 points, so it sums to 58,
contains exactly one 12 and scores exactly ten countries; nobody votes for itself.
If the cleaning in pipeline.py is broken, one of these asserts fails.
Usage: cd src && python test_quality.py   (reads S3 on Onyxia, ./data with DATA_ROOT=../data)
"""
import config as C

BALLOT_POINTS = 58   # 1+2+3+4+5+6+7+8+10+12
SCORED_COUNTRIES = 10


def main():
    con = C.duckdb_connect()
    con.execute(f"CREATE TABLE v AS SELECT * FROM read_parquet('{C.CLEAN_VOTES}')")
    rows = con.execute("SELECT count(*) FROM v").fetchone()[0]
    assert rows > 0, "votes_clean.parquet is empty"

    # one ballot = same year, show (edition), voter and jury/televote
    ballots = con.execute("""
        SELECT year, edition, from_country, jt, sum(points) AS total,
               count(*) FILTER (WHERE points = 12) AS n12,
               count(*) FILTER (WHERE points > 0)  AS n_scored
        FROM v GROUP BY year, edition, from_country, jt""").df()

    bad_sum = ballots[ballots.total != BALLOT_POINTS]
    assert bad_sum.empty, f"{len(bad_sum)} ballots do not sum to {BALLOT_POINTS}:\n{bad_sum.head()}"

    bad_12 = ballots[ballots.n12 != 1]
    assert bad_12.empty, f"{len(bad_12)} ballots without exactly one 12:\n{bad_12.head()}"

    bad_n = ballots[ballots.n_scored != SCORED_COUNTRIES]
    assert bad_n.empty, f"{len(bad_n)} ballots without {SCORED_COUNTRIES} scored countries:\n{bad_n.head()}"

    self_votes = con.execute("SELECT count(*) FROM v WHERE from_country = to_country").fetchone()[0]
    assert self_votes == 0, f"{self_votes} rows where a country votes for itself"

    print(f"OK: {rows} rows, {len(ballots)} ballots: all sum to {BALLOT_POINTS}, "
          f"one 12, {SCORED_COUNTRIES} scored countries, no self-vote")


if __name__ == "__main__":
    main()
