"""Replay ordered change capture for the market's stall signage.

A partition stream is owned by one physical stall console (machine) at a
time. When the console is replaced, the replacement machine reuses sequence
and event numbers from 1 inside the same stream. A handover note names the
old and new machines and the old machine's final sequence; the new machine's
events are staged on arrival but only released once the old machine reaches
its final sequence without gaps or contradictions.
"""

import re
from itertools import groupby
from operator import itemgetter

from src.services import marquee_store as store


_MAX_SEQUENCE = 2**53 - 1
_IDENTIFIER = re.compile(r'[A-Za-z0-9][A-Za-z0-9._-]{0,63}')
_ENVELOPE = ('seq', 'event_id', 'sign_id', 'operation', 'content')
_OPERATIONS = {'put': '更新牌面', 'delete': '撤下牌面'}
_STATES = {'pending': '暂缓', 'applied': '已提交', 'conflict': '矛盾隔离',
           'history': '历史未核实', 'late': '迟到暂存'}
_HANDOVER_STATES = {'pending': '待生效', 'switched': '已切换', 'rejected': '已退回'}


def _sample_event(batch, stream, machine, sequence, sign_id, content, operation='put'):
    return dict(batch=batch, stream=stream, machine_id=machine, sequence=sequence,
                event_id=f'E-{sequence}', sign_id=sign_id, operation=operation, content=content)


SPEC = {
    'name': '灯窗市集 08:00 开市牌面发布',
    'summary': '按档口流的连续序号发布牌面更新，管理台换机时凭交接单放行新机序号，保留缺位与矛盾的证据。',
    'customer': '灯窗市集·营运发布组',
    'entity_labels': ['牌面回放档案', '断点续放', '换机交接单', '牌面发布单'],
    'field_labels': {
        'checkpoints': '起始消费位点', 'snapshot': '位点对应的在用牌面快照', 'events': '到货事件',
        'handovers': '管理台换机交接单',
        'stream': '分区流', 'machine_id': '管理台机号', 'sequence': '流内序号', 'batch': '到货批号',
        'event_id': '事件编号', 'sign_id': '牌面编号', 'operation': '动作（put / delete）',
        'content': '牌面内容', 'old_machine': '旧机编号', 'new_machine': '新机编号',
        'last_sequence': '旧机末号',
    },
    'guidance': ('录入昨夜位点、在用机号与完整牌面快照，再按交付次序填写到货批号。'
                 '换机时随批填写交接单：新机事件先到照收暂存，旧机无缺号、无矛盾走到末号后才放行新机首号；'
                 '位点已越过末号的交接单退回。撤牌动作填 delete，内容留空。'),
    'sample': {
        'checkpoints': [
            {'stream': 'NORTH', 'machine_id': 'M-N1', 'sequence': 12},
            {'stream': 'SOUTH', 'machine_id': 'M-S1', 'sequence': 4},
            {'stream': 'WEST', 'machine_id': 'M-W1', 'sequence': 0},
        ],
        'snapshot': [
            {'stream': 'NORTH', 'machine_id': 'M-N1', 'sign_id': 'N-07', 'sequence': 12, 'content': '桂花米酿｜22元'},
            {'stream': 'NORTH', 'machine_id': 'M-N1', 'sign_id': 'N-08', 'sequence': 11, 'content': '青团｜12元'},
            {'stream': 'SOUTH', 'machine_id': 'M-S1', 'sign_id': 'S-02', 'sequence': 4, 'content': '烤梨｜16元'},
        ],
        'events': [
            _sample_event(1, 'NORTH', 'M-N1', 14, 'N-07', '桂花米酿｜18元'),
            _sample_event(1, 'SOUTH', 'M-S1', 5, 'S-02', '烤梨｜14元'),
            _sample_event(1, 'NORTH', 'M-N1', 14, 'N-07', '桂花米酿｜18元'),
            _sample_event(1, 'WEST', 'M-W1', 1, 'W-03', '冰粉｜10元'),
            _sample_event(2, 'NORTH', 'M-N1', 16, 'N-10', '杏仁茶｜12元'),
            _sample_event(2, 'NORTH', 'M-N1', 15, 'N-09', '红糖糍粑｜15元'),
            _sample_event(2, 'NORTH', 'M-N1', 13, 'N-08', '', 'delete'),
            _sample_event(2, 'NORTH', 'M-N1', 15, 'N-09', '红糖糍粑｜17元'),
            _sample_event(2, 'SOUTH', 'M-S1', 7, 'S-02', '烤梨｜13元'),
            _sample_event(2, 'WEST', 'M-W1', 2, 'W-03', '', 'delete'),
            _sample_event(3, 'SOUTH', 'M-S1', 5, 'S-02', '烤梨｜15元'),
            _sample_event(3, 'NORTH', 'M-N1', 14, 'N-07', '桂花米酿｜18元'),
            # 新机记录先到：随交接单到货，旧机走到末号后才放行。
            _sample_event(3, 'SOUTH', 'M-S2', 1, 'S-05', '豆花｜9元'),
            # 西区在第 2 批完成切换，新机首号第 3 批放行。
            _sample_event(3, 'WEST', 'M-W2', 1, 'W-04', '柠檬水｜12元'),
            # 切换后迟到的旧机事件：照旧核对，不再改牌面。
            _sample_event(3, 'WEST', 'M-W1', 3, 'W-05', '酸梅汤｜11元'),
            _sample_event(3, 'WEST', 'M-W1', 1, 'W-03', '冰粉｜12元'),
        ],
        'handovers': [
            {'batch': 2, 'stream': 'WEST', 'old_machine': 'M-W1', 'new_machine': 'M-W2', 'last_sequence': 2},
            {'batch': 3, 'stream': 'SOUTH', 'old_machine': 'M-S1', 'new_machine': 'M-S2', 'last_sequence': 7},
            {'batch': 3, 'stream': 'NORTH', 'old_machine': 'M-N1', 'new_machine': 'M-N2', 'last_sequence': 10},
        ],
    },
    'expect': {'已提交事件数': 6, '重投忽略数': 2, '矛盾隔离事件数': 4, '历史未核实数': 0,
               '暂缓事件数': 3, '迟到旧机事件数': 1, '缺口流数': 1, '矛盾阻塞流数': 1,
               '换机切换次数': 1, '交接单退回数': 1, '待生效交接单数': 1, '在用牌面数': 3},
}


def _rows(payload, key, limit):
    value = payload.get(key)
    if not isinstance(value, list) or len(value) > limit or any(not isinstance(row, dict) for row in value):
        raise ValueError(f'「{SPEC["field_labels"][key]}」需为最多 {limit} 行的对象数组')
    return value


def _identifier(row, field, label):
    value = row.get(field)
    if not isinstance(value, str) or not _IDENTIFIER.fullmatch(value):
        raise ValueError(f'{label}的「{SPEC["field_labels"][field]}」需为 1–64 位字母、数字、点、下划线或连字符，首位须为字母或数字')
    return value


def _number(row, field, minimum, label):
    value = row.get(field)
    if type(value) is not int or not minimum <= value <= _MAX_SEQUENCE:
        raise ValueError(f'{label}的「{SPEC["field_labels"][field]}」需为 {minimum} 至 {_MAX_SEQUENCE} 的整数')
    return value


def _content(row, operation, label):
    value = row.get('content')
    if operation == 'delete':
        if value != '':
            raise ValueError(f'{label}的撤牌内容须为空字符串')
        return
    if not isinstance(value, str) or not value.strip() or len(value) > 240:
        raise ValueError(f'{label}的牌面内容需为 1–240 字符的非空正文')
    try:
        value.encode('utf-8')
    except UnicodeEncodeError:
        raise ValueError(f'{label}的牌面内容包含无效的 Unicode 字符') from None


def validate(payload):
    if not isinstance(payload, dict):
        raise ValueError('回放输入需为对象')
    offsets = {}
    for index, row in enumerate(_rows(payload, 'checkpoints', 100), 1):
        label = f'起始位点第 {index} 行'
        stream = _identifier(row, 'stream', label)
        if stream in offsets:
            raise ValueError(f'{label}的流 {stream} 已登记起始位点')
        machine = _identifier(row, 'machine_id', label)
        offsets[stream] = {'machine_id': machine, 'seq': _number(row, 'sequence', 0, label)}
    if not offsets:
        raise ValueError('至少登记一条流的起始位点')

    sign_keys = set()
    for index, row in enumerate(_rows(payload, 'snapshot', 1000), 1):
        label = f'牌面快照第 {index} 行'
        stream = _identifier(row, 'stream', label)
        machine = _identifier(row, 'machine_id', label)
        sign_id = _identifier(row, 'sign_id', label)
        sequence = _number(row, 'sequence', 1, label)
        _content(row, 'put', label)
        if stream not in offsets or sequence > offsets[stream]['seq']:
            raise ValueError(f'{label}的序号须处在已登记流的起始位点内')
        if machine != offsets[stream]['machine_id']:
            raise ValueError(f'{label}的来源机号 {machine} 与该流起始位点的在用机号 {offsets[stream]["machine_id"]} 不一致')
        if (stream, sign_id) in sign_keys:
            raise ValueError(f'{label}的牌面 {sign_id} 在流 {stream} 中已登记')
        sign_keys.add((stream, sign_id))

    for index, row in enumerate(_rows(payload, 'events', 1000), 1):
        label = f'到货事件第 {index} 行'
        stream = _identifier(row, 'stream', label)
        if stream not in offsets:
            raise ValueError(f'{label}的流 {stream} 缺少起始位点')
        _identifier(row, 'machine_id', label)
        _identifier(row, 'event_id', label)
        _identifier(row, 'sign_id', label)
        _number(row, 'batch', 1, label)
        _number(row, 'sequence', 1, label)
        operation = row.get('operation')
        if operation not in ('put', 'delete'):
            raise ValueError(f'{label}的动作须为 put 或 delete')
        _content(row, operation, label)

    for index, row in enumerate(_rows(payload, 'handovers', 100), 1):
        label = f'换机交接单第 {index} 行'
        stream = _identifier(row, 'stream', label)
        if stream not in offsets:
            raise ValueError(f'{label}的流 {stream} 缺少起始位点')
        old_machine = _identifier(row, 'old_machine', label)
        new_machine = _identifier(row, 'new_machine', label)
        if old_machine == new_machine:
            raise ValueError(f'{label}的新旧机号不能相同')
        _number(row, 'batch', 1, label)
        _number(row, 'last_sequence', 1, label)


def _handover_eligibility(handover, active_machine, offset_seq, pending):
    """Pure decision for registering a handover note arriving with a batch."""
    if pending is not None:
        return 'rejected', f'该流已有待生效交接单（单号 {pending["handover_id"]}），本单退回'
    if active_machine != handover['old_machine']:
        return 'rejected', f'当前在用机号为 {active_machine}，与交接单旧机 {handover["old_machine"]} 不符，本单退回'
    if offset_seq > handover['last_seq']:
        return 'rejected', (f'位点 {offset_seq} 已越过旧机 {handover["old_machine"]} 末号 '
                            f'{handover["last_seq"]}，交接单退回')
    return 'pending', f'等待旧机 {handover["old_machine"]} 无缺号、无矛盾地走至末号 {handover["last_seq"]}'


def _classify_arrival(event, matches, active_machine, offset_seq, pending_new_machine, closed_seq):
    """Pure disposition for one staged receipt.

    Returns (state, reason). ``matches`` are same-machine journal rows whose
    sequence or event id overlaps the incoming envelope.
    """
    for prior in matches:
        if all(prior[key] == event[key] for key in _ENVELOPE):
            return 'duplicate', f'与接收行 {prior["receipt"]} 的事件信封完全一致'
    if matches:
        return 'conflict', f'与接收行 {matches[0]["receipt"]} 的事件序号或事件编号重叠，信封内容不同'
    if event['machine_id'] == active_machine:
        if event['seq'] <= offset_seq:
            return 'history', '序号处在当前位点内，缺少原始事件信封供核对'
        return 'pending', ''
    if event['machine_id'] == pending_new_machine:
        return 'pending', f'新机 {event["machine_id"]} 记录先到暂存，等待交接放行'
    if closed_seq is not None:
        if event['seq'] <= closed_seq:
            return 'history', (f'换机后迟到：序号处在旧机 {event["machine_id"]} 末号 {closed_seq} 之内，'
                               '缺少原始事件信封供核对，不改牌面')
        return 'late', f'换机后迟到的旧机 {event["machine_id"]} 事件，照旧核对但不再改牌面'
    return 'late', (f'机号 {event["machine_id"]} 不是当前在用机号，事件照旧核对，'
                    '但不参与位点推进、不改牌面')


def _blocker(waiting, offset):
    if not waiting:
        return '已追平', '', '', '收到的连续事件已处理'
    first = waiting[0]
    if first['seq'] > offset + 1:
        return '缺号待补', offset + 1, first['seq'] - 1, f'已收到后续序号 {first["seq"]}'
    return '矛盾待核', first['seq'], first['seq'], f'核对接收行 {first["receipt"]} 的事件信封'


def _progress_row(batch, stream, machine, previous, offset, waiting, handover_action):
    state, start, end, detail = _blocker(waiting, offset)
    return {'到货批号': batch, '分区流': stream, '在用机号': machine, '原位点': previous,
            '提交事件数': offset - previous, '交接动作': handover_action, '续放状态': state,
            '阻塞起号': start, '阻塞止号': end, '依据': detail}


def _consume(conn, stream, machine, offset):
    waiting = store.waiting_events(conn, stream, machine, offset)
    for event in waiting:
        if event['seq'] != offset + 1 or event['state'] != 'pending':
            break
        store.apply_event(conn, event)
        offset = event['seq']
    return offset, waiting


def _stage(conn, event, active_machine, offset_seq, pending_new_machine, closed_seq):
    matches = store.journal_matches(conn, event)
    state, reason = _classify_arrival(event, matches, active_machine, offset_seq,
                                      pending_new_machine, closed_seq)
    if state == 'duplicate':
        return {**event, 'state': 'duplicate', 'reason': reason}
    if state == 'conflict':
        store.quarantine_pending(conn, event)
    store.insert_receipt(conn, event, state, reason)
    return None


def _invalidate_handover(conn, stream, machine, offset, waiting, handover):
    """Reject a pending handover whose final-sequence premise no longer holds.

    If the old machine still owns the stream and an observed sequence moves
    beyond the declared final sequence (whether consumed or merely waiting),
    the handover note cannot ever be satisfied and is rejected.
    """
    if not handover or machine != handover['old_machine']:
        return handover
    beyond = waiting and waiting[0]['seq'] > handover['last_seq']
    if offset > handover['last_seq'] or beyond:
        reason = (f'旧机 {machine} 出现超过末号 {handover["last_seq"]} 的序号 '
                  f'{max(offset, waiting[0]["seq"]) if waiting else offset}，交接前提不成立，交接单退回')
        store.mark_handover_rejected(conn, handover['handover_id'], reason)
        return None
    return handover


def _apply_batch(conn, batch, handovers, events):
    duplicates, progress = [], []
    with conn.begin():
        offset_rows = store.read_offsets(conn)
        # 已切换交接单：stream -> {旧机号: 末号}，用于识别切换后迟到的旧机事件。
        closed = {}
        for row in store.read_handovers(conn):
            if row['state'] == 'switched':
                closed.setdefault(row['stream'], {})[row['old_machine']] = row['last_seq']

        # 交接单随批到货，先登记；新机事件随后才能识别为“先到暂存”。
        touched = sorted({row['stream'] for row in handovers} | {event['stream'] for event in events})
        for handover in handovers:
            stream = handover['stream']
            current = offset_rows[stream]
            pending = store.pending_handover(conn, stream)
            state, reason = _handover_eligibility(handover, current['machine_id'], current['seq'], pending)
            store.insert_handover(conn, handover, state, reason)

        for event in events:
            stream = event['stream']
            pending = store.pending_handover(conn, stream)
            pending_new = pending['new_machine'] if pending else None
            closed_seq = closed.get(stream, {}).get(event['machine_id'])
            duplicate = _stage(conn, event, offset_rows[stream]['machine_id'],
                               offset_rows[stream]['seq'], pending_new, closed_seq)
            if duplicate is not None:
                duplicates.append(duplicate)

        for stream in touched:
            current = offset_rows[stream]
            machine, previous = current['machine_id'], current['seq']
            offset, waiting = _consume(conn, stream, machine, previous)
            if offset != previous:
                store.advance_offset(conn, stream, machine, offset)
            action = ''

            handover = _invalidate_handover(conn, stream, machine, offset, waiting,
                                            store.pending_handover(conn, stream))
            if handover and machine == handover['old_machine'] and offset == handover['last_seq']:
                # 旧机无缺号、无矛盾走到末号：交接与位点一起切换，牌面投影保持不动。
                store.mark_handover_switched(conn, handover['handover_id'], batch)
                store.advance_offset(conn, stream, handover['new_machine'], 0)
                action = f'旧机 {machine} 走至末号 {offset}，切换到新机 {handover["new_machine"]}，原牌面继续有效'
                progress.append(_progress_row(batch, stream, machine, previous, offset,
                                              waiting[offset - previous:], action))
                machine, previous = handover['new_machine'], 0
                offset, waiting = _consume(conn, stream, machine, 0)
                if offset:
                    store.advance_offset(conn, stream, machine, offset)
                action = f'新机 {machine} 自首号放行，暂存记录按序提交'
            progress.append(_progress_row(batch, stream, machine, previous, offset,
                                          waiting[offset - previous:], action))
    return duplicates, progress


def _arrival_events(rows):
    return sorted([
        dict(receipt=index, batch_no=row['batch'], stream=row['stream'],
             machine_id=row['machine_id'], seq=row['sequence'], event_id=row['event_id'],
             sign_id=row['sign_id'], operation=row['operation'], content=row['content'])
        for index, row in enumerate(rows, 1)
    ], key=itemgetter('batch_no'))


def _arrival_handovers(rows):
    return sorted([
        dict(handover_id=index, batch_no=row['batch'], stream=row['stream'],
             old_machine=row['old_machine'], new_machine=row['new_machine'],
             last_seq=row['last_sequence'])
        for index, row in enumerate(rows, 1)
    ], key=itemgetter('batch_no'))


def _event_row(event):
    state = event['state']
    if state == 'duplicate':
        label, reason = '重投忽略', event['reason']
    else:
        label = _STATES[state]
        reason = event['reason'] or ('已随位点提交' if state == 'applied' else '等待本流解除前序阻塞')
    return {'接收行': event['receipt'], '到货批号': event['batch_no'], '分区流': event['stream'],
            '机号': event['machine_id'], '序号': event['seq'], '事件编号': event['event_id'],
            '牌面编号': event['sign_id'], '动作': _OPERATIONS[event['operation']],
            '内容': event['content'], '状态': label, '依据': reason}


def _handover_row(row):
    return {'交接单号': row['handover_id'], '到货批号': row['batch_no'], '分区流': row['stream'],
            '旧机号': row['old_machine'], '新机号': row['new_machine'], '旧机末号': row['last_seq'],
            '处置状态': _HANDOVER_STATES[row['state']], '处置依据': row['reason'],
            '切换批号': row['switched_at_batch'] or ''}


def _stream_handover_status(stream, handovers):
    switched = [row for row in handovers if row['stream'] == stream and row['state'] == 'switched']
    pending = [row for row in handovers if row['stream'] == stream and row['state'] == 'pending']
    rejected = [row for row in handovers if row['stream'] == stream and row['state'] == 'rejected']
    if switched:
        row = switched[-1]
        return f'已切换：{row["old_machine"]} → {row["new_machine"]}（第 {row["switched_at_batch"]} 批）'
    if pending:
        row = pending[-1]
        return f'待生效：{row["old_machine"]} → {row["new_machine"]}，等待旧机走至末号 {row["last_seq"]}'
    if rejected:
        return f'交接单退回：{rejected[-1]["reason"]}'
    return '无交接'


def solve(payload, engine):
    validate(payload)
    events_by_batch = {batch: list(rows) for batch, rows in
                       groupby(_arrival_events(payload['events']), key=itemgetter('batch_no'))}
    handovers_by_batch = {batch: list(rows) for batch, rows in
                          groupby(_arrival_handovers(payload['handovers']), key=itemgetter('batch_no'))}
    duplicates, progress = [], []
    with store.isolated_replay(engine) as conn:
        store.initialize(conn, payload['checkpoints'], payload['snapshot'])
        for batch in sorted(set(events_by_batch) | set(handovers_by_batch)):
            repeated, committed = _apply_batch(conn, batch,
                                               handovers_by_batch.get(batch, []),
                                               events_by_batch.get(batch, []))
            duplicates.extend(repeated)
            progress.extend(committed)
        with conn.begin():
            handovers = store.read_handovers(conn)
            offsets = []
            for stream, current in store.read_offsets(conn).items():
                waiting = store.waiting_events(conn, stream, current['machine_id'], current['seq'])
                state, start, end, detail = _blocker(waiting, current['seq'])
                offsets.append({'分区流': stream, '在用机号': current['machine_id'],
                                '消费位点': current['seq'], '交接状态': _stream_handover_status(stream, handovers),
                                '续放状态': state, '阻塞起号': start, '阻塞止号': end, '依据': detail})
            signs = [{'分区流': row['stream'], '牌面编号': row['sign_id'], '当前内容': row['content'],
                      '来源序号': row['seq'], '来源机号': row['source_machine']}
                     for row in store.read_projection(conn)]
            journal = store.read_journal(conn)
    events = [_event_row(event) for event in
              sorted([*journal, *duplicates], key=itemgetter('batch_no', 'receipt'))]
    metrics = {
        '已提交事件数': sum(row['state'] == 'applied' for row in journal),
        '重投忽略数': len(duplicates),
        '矛盾隔离事件数': sum(row['state'] == 'conflict' for row in journal),
        '历史未核实数': sum(row['state'] == 'history' for row in journal),
        '暂缓事件数': sum(row['state'] == 'pending' for row in journal),
        '迟到旧机事件数': sum(row['state'] == 'late' for row in journal),
        '缺口流数': sum(row['续放状态'] == '缺号待补' for row in offsets),
        '矛盾阻塞流数': sum(row['续放状态'] == '矛盾待核' for row in offsets),
        '换机切换次数': sum(row['state'] == 'switched' for row in handovers),
        '交接单退回数': sum(row['state'] == 'rejected' for row in handovers),
        '待生效交接单数': sum(row['state'] == 'pending' for row in handovers),
        '在用牌面数': len(signs),
    }
    return {
        'summary': (f'本轮提交 {metrics["已提交事件数"]} 条变更，发布单有 {len(signs)} 块在用牌面。'
                    f'完成换机切换 {metrics["换机切换次数"]} 次，退回交接单 {metrics["交接单退回数"]} 张，'
                    f'{metrics["缺口流数"]} 条流待补号，{metrics["矛盾阻塞流数"]} 条流待核对矛盾事件。'),
        'metrics': metrics,
        'sections': [
            {'title': '牌面发布单', 'rows': signs},
            {'title': '分区位点与交接状态', 'rows': offsets},
            {'title': '换机交接单处置', 'rows': [_handover_row(row) for row in handovers]},
            {'title': '分批推进记录', 'rows': progress},
            {'title': '事件接收与处置', 'rows': events},
        ],
    }
