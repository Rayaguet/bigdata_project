"""Shared configuration for the Eurovision voting-bias pipeline.

Every path is built from DATA_ROOT, so the same code runs:
  - on Onyxia, against the MinIO S3 storage:  DATA_ROOT=s3://<onyxia-user>/eurovision
  - on a laptop, against a local folder:      DATA_ROOT=./data
"""
import os

# On Onyxia, AWS_S3_ENDPOINT, AWS_ACCESS_KEY_ID, AWS_SECRET_ACCESS_KEY and
# AWS_SESSION_TOKEN are injected automatically in every service (VSCode, Jupyter, Job).
S3_ENDPOINT = os.environ.get("AWS_S3_ENDPOINT", "minio.lab.sspcloud.fr").replace("https://", "").rstrip("/")

def onyxia_user():
    """Onyxia user name = name of the personal S3 bucket.
    ONYXIA_USER is not set on every Onyxia instance, so fall back on the namespace (user-<name>)."""
    if os.environ.get("ONYXIA_USER"):
        return os.environ["ONYXIA_USER"]
    ns = os.environ.get("KUBERNETES_NAMESPACE", "")
    return ns[len("user-"):] if ns.startswith("user-") else None


_user = onyxia_user()
_default_root = f"s3://{_user}/eurovision" if _user else "./data"
DATA_ROOT = os.environ.get("DATA_ROOT", _default_root).rstrip("/")

RAW = f"{DATA_ROOT}/raw"
PROCESSED = f"{DATA_ROOT}/processed"

RAW_VOTES = f"{RAW}/eurovision-votes.csv"
RAW_CONTESTANTS = f"{RAW}/eurovision.csv"

CLEAN_VOTES = f"{PROCESSED}/votes_clean.parquet"
QUALITY_REPORT = f"{PROCESSED}/quality_report.json"
PAIR_BIAS_ALLTIME = f"{PROCESSED}/pair_bias_1975_2022.parquet"
PAIR_BIAS_SPLIT = f"{PROCESSED}/pair_bias_jury_vs_televote_2016_2022.parquet"
SUMMARY = f"{PROCESSED}/summary_jury_vs_televote.json"
VERIFICATION = f"{PROCESSED}/verification_report.json"

# Minimum number of shows in which voter A could vote for B before a pair is kept.
MIN_SHOWS_ALLTIME = 10
MIN_SHOWS_SPLIT = 4

# Historical names -> one canonical name (data-quality step).
COUNTRY_ALIASES = {
    "The Netherlands": "Netherlands",
    "F.Y.R. Macedonia": "North Macedonia",
    "Macedonia": "North Macedonia",
}


def is_s3() -> bool:
    return DATA_ROOT.startswith("s3://")


def duckdb_connect():
    """Return a DuckDB connection able to read/write DATA_ROOT (local or S3)."""
    import duckdb

    con = duckdb.connect()
    if is_s3():
        con.execute("INSTALL httpfs; LOAD httpfs;")
        con.execute(
            """
            CREATE OR REPLACE SECRET onyxia_s3 (
                TYPE s3,
                KEY_ID ?, SECRET ?, SESSION_TOKEN ?,
                ENDPOINT ?, URL_STYLE 'path', REGION 'us-east-1'
            )
            """,
            [
                os.environ["AWS_ACCESS_KEY_ID"],
                os.environ["AWS_SECRET_ACCESS_KEY"],
                os.environ.get("AWS_SESSION_TOKEN", ""),
                S3_ENDPOINT,
            ],
        )
    else:
        os.makedirs(PROCESSED, exist_ok=True)
    return con


def open_text(path: str):
    """Open a text file locally or on S3 (used by the independent verification)."""
    if path.startswith("s3://"):
        import s3fs

        fs = s3fs.S3FileSystem(client_kwargs={"endpoint_url": f"https://{S3_ENDPOINT}"})
        return fs.open(path, "r", encoding="utf-8")
    return open(path, "r", encoding="utf-8")


def write_text(path: str, text: str):
    if path.startswith("s3://"):
        import s3fs

        fs = s3fs.S3FileSystem(client_kwargs={"endpoint_url": f"https://{S3_ENDPOINT}"})
        with fs.open(path, "w", encoding="utf-8") as f:
            f.write(text)
    else:
        os.makedirs(os.path.dirname(path), exist_ok=True)
        with open(path, "w", encoding="utf-8") as f:
            f.write(text)
