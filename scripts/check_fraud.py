from __future__ import annotations

from typing import List, Tuple

from sqlalchemy import create_engine, text

DB_USER = "ledger_admin"
DB_PASSWORD = "ledger_admin_password"
DB_HOST = "localhost"
DB_PORT = 5433
DB_NAME = "financial_ledger"

QUERY = """
SELECT id, account_id, amount, currency, reason, timestamp
FROM suspicious_transactions
ORDER BY timestamp DESC
LIMIT 5;
"""


def fetch_recent_transactions() -> List[Tuple]:
    engine = create_engine(
        f"postgresql+psycopg2://{DB_USER}:{DB_PASSWORD}@{DB_HOST}:{DB_PORT}/{DB_NAME}",
        future=True,
    )
    with engine.connect() as connection:
        rows = connection.execute(text(QUERY)).fetchall()
    return rows


def main() -> None:
    rows = fetch_recent_transactions()
    if not rows:
        print("No suspicious transactions found.")
        return

    print("Last 5 suspicious transactions:")
    for row in rows:
        print(
            f"- id={row.id} account={row.account_id} amount={row.amount} "
            f"currency={row.currency} reason={row.reason} timestamp={row.timestamp}"
        )


if __name__ == "__main__":
    main()

