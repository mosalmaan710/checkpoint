"""Database connection helpers."""
import os
from pathlib import Path

import psycopg
from dotenv import load_dotenv

load_dotenv()
DATABASE_URL = os.getenv("DATABASE_URL", "postgresql://checkpoint:checkpoint@localhost:5432/checkpoint")
SCHEMA = Path(__file__).parent / "schema.sql"


def connect() -> psycopg.Connection:
    """Open one connection to Postgres. Changes are saved only when you call conn.commit()."""
    return psycopg.connect(DATABASE_URL)


def reset_schema() -> None:
    """Delete and recreate all tables (fine while learning; real migrations come later)."""
    with connect() as conn:
        conn.execute(SCHEMA.read_text())
        conn.commit()