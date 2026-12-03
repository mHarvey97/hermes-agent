"""99ce345 delayed-ACK/fencing cases ported to 82d59654's persistence interface.

Synthetic loopback WebSocket and disposable SQLite only. Budget derivation and
bounded exact-retry recovery are separately covered by the upstream suites.
"""
import threading
import time

import pytest

from tests.agent.test_worker_rpc_connection_reuse import owner
from tests.fixtures.storage_holder import raw_holder
from tests.fixtures.storage_seed import seed_session
from tests.gateway.fixtures.storage_handles import storage_handle, close_storage_handles


def test_committed_receipt_delayed_past_old_deadline_does_not_poison_worker(owner, tmp_path):
    from agent.runtime_session_store import RuntimeSessionStore, WorkerRPC
    db = storage_handle(tmp_path / 'owner')
    rpc = WorkerRPC(tmp_path)
    store = None
    committed = threading.Event()
    try:
        seed_session(db, 'synthetic', 'cli')
        epoch = db.runtime.begin_epoch(instance_id='synthetic-owner')
        scope = dict(epoch=epoch, execution_id='synthetic-worker', session_id='synthetic', generation=0)
        db.worker_executions.register(**scope, kind='compute', adoption_secret='synthetic-secret')

        def persist(params):
            result = db.worker_executions.persist_operation(**params)
            if params['sequence'] == 1:
                owner.relay.stall(21.0)
                committed.set()
            return result
        owner.persist = persist
        store = RuntimeSessionStore(rpc, scope, tmp_path / 'outbox')
        started = time.monotonic()
        assert store.refresh_session_turn_lease('synthetic', 'synthetic-holder') is False
        assert committed.is_set() and time.monotonic() - started >= 20.0
        assert store.failure is None and store.journal['pending'] == []
        assert store.try_acquire_session_turn_lease('synthetic', 'next-turn') is True
        assert store._apply('execution.finish', {}) == {'status': 'terminal'}
        assert raw_holder(db)._read_one('SELECT COUNT(*) FROM worker_receipts')[0] == 3
        assert raw_holder(db)._read_one('SELECT status FROM worker_executions')[0] == 'terminal'
        assert owner.requests == ['worker.persist'] * 3
        assert owner.connections == 1
    finally:
        if store is not None:
            store._outbox_owner.close()
        rpc.close()
        db.close()


@pytest.mark.parametrize(('change', 'reason'), [
    ({'execution_id': 'unknown'}, 'not_found'),
    ({'session_id': 'foreign'}, 'permission_denied'),
    ({'generation': 99}, 'stale_generation'),
])
def test_unknown_or_foreign_execution_remains_fail_closed(tmp_path, change, reason):
    from persistence.core.errors import AuthorityRefusal
    db = storage_handle(tmp_path)
    try:
        seed_session(db, 'synthetic', 'cli')
        seed_session(db, 'foreign', 'cli')
        epoch = db.runtime.begin_epoch(instance_id='synthetic-owner')
        scope = dict(epoch=epoch, execution_id='synthetic-worker', session_id='synthetic', generation=0)
        db.worker_executions.register(**scope, kind='compute', adoption_secret='synthetic-secret')
        with pytest.raises(AuthorityRefusal, match=reason):
            db.worker_executions.persist_operation(**(scope | change), sequence=1,
                operation='turn.renew', payload={'holder': 'h', 'ttl_seconds': 300.0})
        assert raw_holder(db)._read_one('SELECT COUNT(*) FROM worker_receipts')[0] == 0
        assert raw_holder(db)._read_one('SELECT last_sequence FROM worker_executions')[0] == 0
    finally:
        db.close()


def test_unknown_kanban_receipt_never_becomes_success(tmp_path, monkeypatch):
    from gateway import session_kanban
    from hermes_cli.gateway_client import GatewayClientError
    from hermes_cli.kanban_worker_client import _exit_code
    monkeypatch.setattr(session_kanban, 'worker_result', lambda *a: {'exit_code': 0})
    with pytest.raises(GatewayClientError, match='Kanban execution unknown; retained by owner'):
        _exit_code({'status': 'unknown'}, {}, str(tmp_path / 'kanban.db'))
