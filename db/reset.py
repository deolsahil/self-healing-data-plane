"""
Reset all self_healing_db tables.

Usage:
    python db/reset.py            # truncate all tables, keep structure
    python db/reset.py --drop     # drop + recreate all tables (full wipe)
"""
import os
import sys

import psycopg2

PG = dict(
    host     = os.getenv("PG_HOST",     "localhost"),
    port     = int(os.getenv("PG_PORT", "5432")),
    dbname   = os.getenv("PG_DB",       "self_healing_db"),
    user     = os.getenv("PG_USER",     "postgres"),
    password = os.getenv("PG_PASSWORD", "postgres"),
)

TABLES = [
    "quarantine_transactions",
    "clean_transactions",
    "healing_log",
    "approval_queue",
    "raw_transactions",
]

def truncate(conn):
    with conn.cursor() as cur:
        # CASCADE handles FK references; RESTART IDENTITY resets serial IDs
        cur.execute(
            "TRUNCATE TABLE {} RESTART IDENTITY CASCADE".format(
                ", ".join(TABLES)
            )
        )
    conn.commit()
    print(f"  Truncated {len(TABLES)} tables.")


def drop_and_recreate(conn):
    init_sql = os.path.join(os.path.dirname(__file__), "init.sql")
    with conn.cursor() as cur:
        for t in TABLES:
            cur.execute(f"DROP TABLE IF EXISTS {t} CASCADE")
        print(f"  Dropped {len(TABLES)} tables.")
        if os.path.exists(init_sql):
            cur.execute(open(init_sql).read())
            print("  Recreated tables from db/init.sql.")
        else:
            print("  WARNING: db/init.sql not found — tables dropped but not recreated.")
    conn.commit()


def main():
    drop  = "--drop" in sys.argv

    print(f"Connecting to {PG['dbname']} on {PG['host']}:{PG['port']}…")
    conn = psycopg2.connect(**PG)

    try:
        if drop:
            drop_and_recreate(conn)
        else:
            truncate(conn)

        print("Done.")
    finally:
        conn.close()


if __name__ == "__main__":
    main()
