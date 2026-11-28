"""Connection-scoped InnoDB workspace for one replay."""

from contextlib import contextmanager

from sqlalchemy import text


_TABLES = {
    'marquee_cdc_offsets': '''
        stream VARCHAR(64) CHARACTER SET ascii COLLATE ascii_bin PRIMARY KEY,
        machine_id VARCHAR(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
        seq BIGINT UNSIGNED NOT NULL
    ''',
    'marquee_cdc_projection': '''
        stream VARCHAR(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
        sign_id VARCHAR(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
        content VARCHAR(240) NOT NULL,
        seq BIGINT UNSIGNED NOT NULL,
        source_machine VARCHAR(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
        PRIMARY KEY (stream, sign_id)
    ''',
    'marquee_cdc_journal': '''
        receipt INT UNSIGNED PRIMARY KEY,
        batch_no BIGINT UNSIGNED NOT NULL,
        stream VARCHAR(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
        machine_id VARCHAR(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
        seq BIGINT UNSIGNED NOT NULL,
        event_id VARCHAR(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
        sign_id VARCHAR(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
        operation ENUM('put', 'delete') NOT NULL,
        content VARCHAR(240) NOT NULL,
        state ENUM('pending', 'applied', 'conflict', 'history', 'late') NOT NULL,
        reason VARCHAR(240) NOT NULL,
        KEY stream_machine_sequence (stream, machine_id, seq),
        KEY stream_machine_event (stream, machine_id, event_id)
    ''',
    'marquee_cdc_handovers': '''
        handover_id INT UNSIGNED PRIMARY KEY,
        batch_no BIGINT UNSIGNED NOT NULL,
        stream VARCHAR(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
        old_machine VARCHAR(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
        new_machine VARCHAR(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
        last_seq BIGINT UNSIGNED NOT NULL,
        state ENUM('pending', 'switched', 'rejected') NOT NULL,
        reason VARCHAR(240) NOT NULL,
        switched_at_batch BIGINT UNSIGNED,
        KEY stream_state (stream, state),
        KEY stream_batch (stream, batch_no)
    ''',
}


@contextmanager
def isolated_replay(engine):
    if engine.dialect.name != 'mysql':
        raise ValueError('牌面回放需要 MySQL 8.0')
    with engine.connect().execution_options(isolation_level='READ COMMITTED') as conn:
        try:
            with conn.begin():
                for table, columns in _TABLES.items():
                    conn.exec_driver_sql(
                        f'CREATE TEMPORARY TABLE {table} ({columns}) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4'
                    )
            yield conn
        finally:
            if not conn.invalidated:
                try:
                    conn.rollback()
                    with conn.begin():
                        conn.exec_driver_sql(f'DROP TEMPORARY TABLE IF EXISTS {", ".join(_TABLES)}')
                except Exception:
                    conn.invalidate()
                    raise


def initialize(conn, checkpoints, snapshot):
    with conn.begin():
        conn.execute(text('''
            INSERT INTO marquee_cdc_offsets (stream, machine_id, seq)
            VALUES (:stream, :machine_id, :sequence)
        '''), checkpoints)
        if snapshot:
            conn.execute(text('''
                INSERT INTO marquee_cdc_projection (stream, sign_id, content, seq, source_machine)
                VALUES (:stream, :sign_id, :content, :sequence, :machine_id)
            '''), snapshot)


def journal_matches(conn, event):
    """Same-envelope matching is scoped to one machine inside a stream.

    After a handover the replacement machine reuses sequence and event
    numbers, so envelopes from different machines must never collide.
    """
    return conn.execute(text('''
        SELECT receipt, machine_id, seq, event_id, sign_id, operation, content, state
        FROM marquee_cdc_journal
        WHERE stream = :stream AND machine_id = :machine_id
          AND (seq = :seq OR event_id = :event_id)
        ORDER BY receipt
    '''), event).mappings().all()


def insert_receipt(conn, event, state, reason):
    conn.execute(text('''
        INSERT INTO marquee_cdc_journal
            (receipt, batch_no, stream, machine_id, seq, event_id, sign_id,
             operation, content, state, reason)
        VALUES (:receipt, :batch_no, :stream, :machine_id, :seq, :event_id, :sign_id,
                :operation, :content, :state, :reason)
    '''), {**event, 'state': state, 'reason': reason})


def quarantine_pending(conn, event):
    conn.execute(text('''
        UPDATE marquee_cdc_journal SET state = 'conflict', reason = :reason
        WHERE stream = :stream AND machine_id = :machine_id AND state = 'pending'
          AND (seq = :seq OR event_id = :event_id)
    '''), {**event, 'reason': f'与接收行 {event["receipt"]} 的事件序号或事件编号重叠，信封内容不同'})


def waiting_events(conn, stream, machine_id, offset):
    """Consumable candidates for the active machine, in sequence order."""
    return conn.execute(text('''
        SELECT receipt, stream, machine_id, seq, sign_id, operation, content, state
        FROM marquee_cdc_journal
        WHERE stream = :stream AND machine_id = :machine_id AND seq > :offset
          AND state IN ('pending', 'conflict')
        ORDER BY seq, receipt
    '''), {'stream': stream, 'machine_id': machine_id, 'offset': offset}).mappings().all()


def apply_event(conn, event):
    if event['operation'] == 'delete':
        conn.execute(text('''
            DELETE FROM marquee_cdc_projection WHERE stream = :stream AND sign_id = :sign_id
        '''), event)
    else:
        conn.execute(text('''
            INSERT INTO marquee_cdc_projection (stream, sign_id, content, seq, source_machine)
            VALUES (:stream, :sign_id, :content, :seq, :machine_id)
            ON DUPLICATE KEY UPDATE content = :content, seq = :seq, source_machine = :machine_id
        '''), event)
    conn.execute(text('''
        UPDATE marquee_cdc_journal SET state = 'applied' WHERE receipt = :receipt
    '''), event)


def read_offsets(conn):
    return {row['stream']: {'machine_id': row['machine_id'], 'seq': row['seq']}
            for row in conn.execute(
                text('SELECT stream, machine_id, seq FROM marquee_cdc_offsets ORDER BY stream')).mappings()}


def advance_offset(conn, stream, machine_id, seq):
    conn.execute(text('''
        UPDATE marquee_cdc_offsets SET machine_id = :machine_id, seq = :seq
        WHERE stream = :stream
    '''), {'stream': stream, 'machine_id': machine_id, 'seq': seq})


def read_projection(conn):
    return conn.execute(text('''
        SELECT stream, sign_id, content, seq, source_machine
        FROM marquee_cdc_projection ORDER BY stream, sign_id
    ''')).mappings().all()


def read_journal(conn):
    return conn.execute(text('SELECT * FROM marquee_cdc_journal ORDER BY receipt')).mappings().all()


def pending_handover(conn, stream):
    return conn.execute(text('''
        SELECT handover_id, batch_no, stream, old_machine, new_machine, last_seq,
               state, reason, switched_at_batch
        FROM marquee_cdc_handovers
        WHERE stream = :stream AND state = 'pending'
        ORDER BY handover_id LIMIT 1
    '''), {'stream': stream}).mappings().first()


def insert_handover(conn, handover, state, reason):
    conn.execute(text('''
        INSERT INTO marquee_cdc_handovers
            (handover_id, batch_no, stream, old_machine, new_machine, last_seq, state, reason,
             switched_at_batch)
        VALUES (:handover_id, :batch_no, :stream, :old_machine, :new_machine, :last_seq,
                :state, :reason, NULL)
    '''), {**handover, 'state': state, 'reason': reason})


def mark_handover_switched(conn, handover_id, batch_no):
    conn.execute(text('''
        UPDATE marquee_cdc_handovers
        SET state = 'switched', reason = '', switched_at_batch = :batch_no
        WHERE handover_id = :handover_id
    '''), {'handover_id': handover_id, 'batch_no': batch_no})


def mark_handover_rejected(conn, handover_id, reason):
    conn.execute(text('''
        UPDATE marquee_cdc_handovers SET state = 'rejected', reason = :reason
        WHERE handover_id = :handover_id
    '''), {'handover_id': handover_id, 'reason': reason})


def read_handovers(conn):
    return conn.execute(text('''
        SELECT handover_id, batch_no, stream, old_machine, new_machine, last_seq,
               state, reason, switched_at_batch
        FROM marquee_cdc_handovers ORDER BY handover_id
    ''')).mappings().all()
