from __future__ import annotations

from pathlib import Path

MIGRATIONS_DIR = Path(__file__).parent
ALEMBIC_INI = MIGRATIONS_DIR / "alembic.ini"
