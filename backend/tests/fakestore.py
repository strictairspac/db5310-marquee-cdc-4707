"""In-memory test double matching marquee_store's interface.

The real replay runs on MySQL 8.0 connection-scoped temporary tables.  This
double implements the same call surface with plain dictionaries and snapshot
rollback so the domain handover logic can be exercised with the standard
library only.
"""

import sys
import types

# The production modules import ``sqlalchemy.text``; tests without the
# dependency installed only need a pass-through stub because FakeStore never
# executes SQL.
try:
    import sqlalchemy  # noqa: F401
except ModuleNotFoundError:
    _stub = types.ModuleType('sqlalchemy')
    _stub.text = lambda statement: statement
    sys.modules.setdefault('sqlalchemy', _stub)


class FakeStore:
    def __init__(self, crash_before_commit=0):
        self.crash_before_commit = crash_before_commit
        self._commits_seen = 0
        self.reset()

    def reset(self):
        self.offsets = {}          # stream -> {'machine_id', 'seq'}
        self.projection = {}       # (stream, sign_id) -> row
        self.journal = {}          # receipt -> row
        self.handovers = {}        # handover_id -> row
        self._snapshot = None

    # -- replay plumbing ----------------------------------------------------
    class _Transaction:
        def __init__(self, store):
            self.store = store

        def __enter__(self):
            self.store._snapshot = self.store._dump()
            return self

        def __exit__(self, exc_type, exc, tb):
            if exc_type is None:
                self.store._snapshot = None
            else:
                self.store._restore(self.store._snapshot)
                self.store._snapshot = None
            return False

    def begin(self):
        return self._Transaction(self)

    def _dump(self):
        import copy
        return copy.deepcopy((self.offsets, self.projection, self.journal, self.handovers))

    def _restore(self, snapshot):
        import copy
        self.offsets, self.projection, self.journal, self.handovers = copy.deepcopy(snapshot)

    @staticmethod
    def isolated_replay(engine):
        store = engine

        class _Ctx:
            def __enter__(self):
                return store

            def __exit__(self, *exc):
                return False

        return _Ctx()

    # -- initialization -----------------------------------------------------
    def initialize(self, conn, checkpoints, snapshot):
        for row in checkpoints:
            self.offsets[row['stream']] = {'machine_id': row['machine_id'], 'seq': row['sequence']}
        for row in snapshot:
            stored = dict(row)
            stored['source_machine'] = row['machine_id']
            self.projection[(row['stream'], row['sign_id'])] = stored

    # -- journal ------------------------------------------------------------
    def journal_matches(self, conn, event):
        return [dict(row) for row in self.journal.values()
                if row['stream'] == event['stream']
                and row['machine_id'] == event['machine_id']
                and (row['seq'] == event['seq'] or row['event_id'] == event['event_id'])]

    def insert_receipt(self, conn, event, state, reason):
        row = dict(event)
        row.update(state=state, reason=reason)
        self.journal[event['receipt']] = row

    def quarantine_pending(self, conn, event):
        reason = f'与接收行 {event["receipt"]} 的事件序号或事件编号重叠，信封内容不同'
        for row in self.journal.values():
            if (row['stream'] == event['stream'] and row['machine_id'] == event['machine_id']
                    and row['state'] == 'pending'
                    and (row['seq'] == event['seq'] or row['event_id'] == event['event_id'])):
                row['state'] = 'conflict'
                row['reason'] = reason

    def waiting_events(self, conn, stream, machine_id, offset):
        rows = [dict(row) for row in self.journal.values()
                if row['stream'] == stream and row['machine_id'] == machine_id
                and row['seq'] > offset and row['state'] in ('pending', 'conflict')]
        return sorted(rows, key=lambda row: (row['seq'], row['receipt']))

    def apply_event(self, conn, event):
        key = (event['stream'], event['sign_id'])
        if event['operation'] == 'delete':
            self.projection.pop(key, None)
        else:
            self.projection[key] = {'stream': event['stream'], 'sign_id': event['sign_id'],
                                    'content': event['content'], 'seq': event['seq'],
                                    'source_machine': event['machine_id']}
        self.journal[event['receipt']]['state'] = 'applied'

    # -- offsets ------------------------------------------------------------
    def read_offsets(self, conn):
        return {stream: dict(value) for stream, value in self.offsets.items()}

    def advance_offset(self, conn, stream, machine_id, seq):
        self.offsets[stream] = {'machine_id': machine_id, 'seq': seq}

    # -- projection / journal reads ----------------------------------------
    def read_projection(self, conn):
        return [dict(self.projection[key]) for key in sorted(self.projection)]

    def read_journal(self, conn):
        return [dict(self.journal[key]) for key in sorted(self.journal)]

    # -- handovers ----------------------------------------------------------
    def pending_handover(self, conn, stream):
        for row in self.handovers.values():
            if row['stream'] == stream and row['state'] == 'pending':
                return dict(row)
        return None

    def insert_handover(self, conn, handover, state, reason):
        row = dict(handover)
        row.update(state=state, reason=reason, switched_at_batch=None)
        self.handovers[handover['handover_id']] = row
        self._maybe_crash()

    def mark_handover_switched(self, conn, handover_id, batch_no):
        row = self.handovers[handover_id]
        row['state'] = 'switched'
        row['reason'] = ''
        row['switched_at_batch'] = batch_no
        self._maybe_crash()

    def mark_handover_rejected(self, conn, handover_id, reason):
        row = self.handovers[handover_id]
        row['state'] = 'rejected'
        row['reason'] = reason
        self._maybe_crash()

    def read_handovers(self, conn):
        return [dict(self.handovers[key]) for key in sorted(self.handovers)]

    def _maybe_crash(self):
        if self.crash_before_commit:
            self.crash_before_commit -= 1
            raise RuntimeError('注入故障：批事务提交前失败')
