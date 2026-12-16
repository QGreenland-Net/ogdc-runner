from __future__ import annotations

from pathlib import Path

from sqlalchemy.schema import SchemaItem

MIGRATIONS_DIR = Path(__file__).parent
ALEMBIC_INI = MIGRATIONS_DIR / "alembic.ini"


def include_ogdc_objects(
    _obj: SchemaItem,
    _name: str | None,
    type_: str,
    reflected: bool,
    compare_to: SchemaItem | None,
) -> bool:
    """Restrict Alembic autogenerate to tables defined by OGDC SQLModel metadata.

    The database is shared with other applications (e.g., Argo's archive
    tables). A table that exists in the database (`reflected`) but has no
    matching model (`compare_to is None`) would otherwise be picked up as
    "removed" and a `drop_table` would be generated for it, so we ignore it.

    Only tables are filtered. Columns, indexes, and constraints on our own
    tables are still compared normally. Note that this also means deleting a
    model will not auto-generate a `drop_table`; write that migration by hand.

    See:
    https://alembic.sqlalchemy.org/en/latest/autogenerate.html#omitting-based-on-object
    """
    if type_ == "table" and reflected and compare_to is None:
        return False
    return True
