"""${message}

Revision ID: ${up_revision}
Revises: ${down_revision | comma,n}
Create Date: ${create_date}

"""
from typing import Sequence, Union

from alembic import op
import sqlalchemy as sa
import sqlmodel
${imports if imports else ""}

# revision identifiers, used by Alembic.
revision: str = ${repr(up_revision)}
down_revision: Union[str, Sequence[str], None] = ${repr(down_revision)}
branch_labels: Union[str, Sequence[str], None] = ${repr(branch_labels)}
depends_on: Union[str, Sequence[str], None] = ${repr(depends_on)}


def upgrade() -> None:
    """Upgrade schema."""
    # NOTE: autogenerate ignores tables that have no model (see
    # `include_ogdc_objects` in migrations/__init__.py), so removing a model will
    # NOT generate a `drop_table`. If this revision is meant to drop a table,
    # add `op.drop_table(...)` by hand.
    ${upgrades if upgrades else "pass"}


def downgrade() -> None:
    """Downgrade schema."""
    err_msg = "Downgrades are not supported"
    raise NotImplementedError(err_msg)
