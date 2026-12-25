"""notify_connector_checks

Revision ID: a183ab921776
Revises: 0001
Create Date: 2026-12-23 21:23:36.930775

"""
from typing import Sequence, Union

from alembic import op


revision: str = 'a183ab921776'
down_revision: Union[str, Sequence[str], None] = '0001'
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    op.execute("""
        CREATE FUNCTION notify_connector_checks() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN
            PERFORM pg_notify(TG_ARGV[0], '');
            RETURN NEW;
        END
        $$
    """)
    op.execute("""
        CREATE TRIGGER notify_connector_checks
        AFTER INSERT OR UPDATE OF next_check_at ON integrations
        FOR EACH ROW WHEN (NEW.next_check_at IS NOT NULL)
        EXECUTE FUNCTION notify_connector_checks('connector_checks')
    """)
    op.execute("""
        CREATE TRIGGER notify_topology_source
        AFTER INSERT OR UPDATE OF status, environment_id, type ON integrations
        FOR EACH ROW WHEN (NEW.status = 'connected' AND NEW.type = 'tempo'
                           AND NEW.environment_id IS NOT NULL)
        EXECUTE FUNCTION notify_connector_checks('topology_source')
    """)


def downgrade() -> None:
    op.execute("DROP TRIGGER notify_topology_source ON integrations")
    op.execute("DROP TRIGGER notify_connector_checks ON integrations")
    op.execute("DROP FUNCTION notify_connector_checks()")
