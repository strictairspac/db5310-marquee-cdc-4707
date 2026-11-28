"""Behavioural tests for machine replacement (handover) semantics.

Run with the standard library only::

    PYTHONPATH=backend python3 -m unittest discover -s backend/tests -v
"""

import unittest

from tests.fakestore import FakeStore
from src.services import domain


def solve_with(store, payload=None):
    """Run the real domain logic against an in-memory store."""
    previous = domain.store
    domain.store = store
    try:
        return domain.solve(payload or domain.SPEC['sample'], store)
    finally:
        domain.store = previous


def section(report, title):
    return next(part['rows'] for part in report['sections'] if part['title'] == title)


class SampleScenarioTests(unittest.TestCase):
    def setUp(self):
        self.report = solve_with(FakeStore())
        self.metrics = self.report['metrics']

    def test_expected_metrics(self):
        self.assertEqual(self.metrics, domain.SPEC['expect'])

    def test_west_switches_at_old_machine_end_and_reuses_numbers(self):
        offsets = {row['分区流']: row for row in section(self.report, '分区位点与交接状态')}
        west = offsets['WEST']
        # 旧机 M-W1 末号为 2，切换后位点机号变为新机 M-W2。
        self.assertEqual(west['在用机号'], 'M-W2')
        self.assertEqual(west['消费位点'], 1)
        self.assertIn('已切换', west['交接状态'])

        handovers = section(self.report, '换机交接单处置')
        west_note = next(row for row in handovers if row['分区流'] == 'WEST')
        self.assertEqual(west_note['处置状态'], '已切换')
        self.assertEqual(west_note['切换批号'], 2)

    def test_new_machine_events_are_staged_until_release(self):
        events = {(row['接收行']): row for row in section(self.report, '事件接收与处置')}
        # 接收行 13：南区新机首号在第 3 批先到，但南区旧机卡在缺号 6，仍为暂缓。
        staged = events[13]
        self.assertEqual(staged['机号'], 'M-S2')
        self.assertEqual(staged['状态'], '暂缓')
        self.assertIn('先到暂存', staged['依据'])
        # 接收行 14：西区新机首号在切换同批放行并提交。
        released = events[14]
        self.assertEqual(released['机号'], 'M-W2')
        self.assertEqual(released['状态'], '已提交')

    def test_handover_beyond_current_offset_is_rejected(self):
        handovers = section(self.report, '换机交接单处置')
        north = next(row for row in handovers if row['分区流'] == 'NORTH')
        self.assertEqual(north['处置状态'], '已退回')
        self.assertIn('越过旧机', north['处置依据'])
        offsets = {row['分区流']: row for row in section(self.report, '分区位点与交接状态')}
        self.assertEqual(offsets['NORTH']['在用机号'], 'M-N1')

    def test_south_handover_waits_for_gap(self):
        offsets = {row['分区流']: row for row in section(self.report, '分区位点与交接状态')}
        south = offsets['SOUTH']
        self.assertEqual(south['在用机号'], 'M-S1')
        self.assertIn('待生效', south['交接状态'])
        self.assertEqual(south['续放状态'], '缺号待补')

    def test_late_old_machine_events_keep_board_untouched(self):
        signs = {(row['分区流'], row['牌面编号']): row
                 for row in section(self.report, '牌面发布单')}
        # 旧机 M-W1 迟到的 W-05 从未写入牌面。
        self.assertNotIn(('WEST', 'W-05'), signs)
        # W-03 在旧机 seq2 已撤牌，迟到矛盾（12 元）只隔离不回写。
        self.assertNotIn(('WEST', 'W-03'), signs)
        events = section(self.report, '事件接收与处置')
        late_rows = [row for row in events if row['机号'] == 'M-W1' and row['序号'] in (1, 3)]
        states = {row['序号']: row['状态'] for row in late_rows}
        self.assertEqual(states[3], '迟到暂存')
        self.assertEqual(states[1], '矛盾隔离')
        # 迟到暂存行明确标注不改牌面；矛盾行只入隔离日志，同样不会回写投影。
        late_only = next(row for row in late_rows if row['状态'] == '迟到暂存')
        self.assertIn('不再改牌面', late_only['依据'])

    def test_projection_rows_carry_source_machine(self):
        signs = section(self.report, '牌面发布单')
        west = next(row for row in signs if row['分区流'] == 'WEST')
        self.assertEqual(west['来源机号'], 'M-W2')
        north = next(row for row in signs if row['分区流'] == 'NORTH')
        self.assertEqual(north['来源机号'], 'M-N1')


class SameNumberAcrossMachinesTests(unittest.TestCase):
    def _payload(self):
        checkpoints = [{'stream': 'A', 'machine_id': 'OLD', 'sequence': 1}]
        snapshot = [{'stream': 'A', 'machine_id': 'OLD', 'sign_id': 'A-1',
                     'sequence': 1, 'content': '旧牌｜1元'}]
        events = [
            # 新机先到 seq1，机号隔离所以不与旧机历史冲突。
            dict(batch=1, stream='A', machine_id='NEW', sequence=1, event_id='E-1',
                 sign_id='A-2', operation='put', content='新牌｜2元'),
            # 旧机补齐末号 seq2。
            dict(batch=1, stream='A', machine_id='OLD', sequence=2, event_id='E-2',
                 sign_id='A-1', operation='put', content='旧牌｜3元'),
            # 切换后新机再投同信封，按重投忽略，且不重复切换。
            dict(batch=2, stream='A', machine_id='NEW', sequence=1, event_id='E-1',
                 sign_id='A-2', operation='put', content='新牌｜2元'),
        ]
        handovers = [{'batch': 1, 'stream': 'A', 'old_machine': 'OLD',
                      'new_machine': 'NEW', 'last_sequence': 2}]
        return {'checkpoints': checkpoints, 'snapshot': snapshot,
                'events': events, 'handovers': handovers}

    def test_reused_sequence_does_not_collide_between_machines(self):
        report = solve_with(FakeStore(), self._payload())
        events = section(report, '事件接收与处置')
        first_new = next(row for row in events if row['接收行'] == 1)
        old_end = next(row for row in events if row['接收行'] == 2)
        repeat = next(row for row in events if row['接收行'] == 3)
        self.assertEqual(first_new['状态'], '已提交')
        self.assertEqual(old_end['状态'], '已提交')
        self.assertEqual(repeat['状态'], '重投忽略')
        self.assertEqual(report['metrics']['重投忽略数'], 1)
        self.assertEqual(report['metrics']['换机切换次数'], 1)
        signs = {(row['牌面编号']): row for row in section(report, '牌面发布单')}
        self.assertEqual(signs['A-2']['来源机号'], 'NEW')
        self.assertEqual(signs['A-1']['来源机号'], 'OLD')

    def test_retry_after_failure_does_not_switch_twice_and_keeps_staged_rows(self):
        payload = self._payload()
        crashing = FakeStore(crash_before_commit=1)
        with self.assertRaises(RuntimeError):
            solve_with(crashing, payload)
        # 故障发生在批 1 事务提交前：整批回滚，暂存记录与交接登记都不落库。
        self.assertEqual(crashing.offsets, {'A': {'machine_id': 'OLD', 'seq': 1}})
        self.assertEqual(crashing.journal, {})
        self.assertEqual(crashing.handovers, {})

        # 用全新仓库按同一档案重算，结果与一次成功完全一致。
        retry = solve_with(FakeStore(), payload)
        once = solve_with(FakeStore(), payload)
        self.assertEqual(retry['metrics'], once['metrics'])
        self.assertEqual(retry['sections'], once['sections'])
        self.assertEqual(retry['metrics']['换机切换次数'], 1)


class HandoverEligibilityTests(unittest.TestCase):
    def _base_payload(self, handover):
        return {
            'checkpoints': [{'stream': 'A', 'machine_id': 'OLD', 'sequence': 5}],
            'snapshot': [],
            'events': [],
            'handovers': [handover],
        }

    def test_wrong_active_machine_is_rejected(self):
        payload = self._base_payload(
            {'batch': 1, 'stream': 'A', 'old_machine': 'OTHER',
             'new_machine': 'NEW', 'last_sequence': 6})
        report = solve_with(FakeStore(), payload)
        note = section(report, '换机交接单处置')[0]
        self.assertEqual(note['处置状态'], '已退回')
        self.assertIn('与交接单旧机', note['处置依据'])

    def test_events_of_rejected_new_machine_never_touch_board(self):
        payload = self._base_payload(
            {'batch': 1, 'stream': 'A', 'old_machine': 'OTHER',
             'new_machine': 'NEW', 'last_sequence': 6})
        payload['events'] = [
            dict(batch=1, stream='A', machine_id='NEW', sequence=1, event_id='E-1',
                 sign_id='A-8', operation='put', content='不应上屏｜1元'),
        ]
        report = solve_with(FakeStore(), payload)
        row = section(report, '事件接收与处置')[0]
        self.assertEqual(row['状态'], '迟到暂存')
        self.assertIn('不是当前在用机号', row['依据'])
        self.assertEqual(section(report, '牌面发布单'), [])
        self.assertEqual(section(report, '分区位点与交接状态')[0]['在用机号'], 'OLD')

    def test_duplicate_pending_handover_is_rejected(self):
        payload = self._base_payload(
            {'batch': 1, 'stream': 'A', 'old_machine': 'OLD',
             'new_machine': 'NEW', 'last_sequence': 8})
        payload['handovers'].append(
            {'batch': 2, 'stream': 'A', 'old_machine': 'OLD',
             'new_machine': 'NEW2', 'last_sequence': 8})
        report = solve_with(FakeStore(), payload)
        notes = section(report, '换机交接单处置')
        self.assertEqual([row['处置状态'] for row in notes], ['待生效', '已退回'])
        self.assertIn('已有待生效交接单', notes[1]['处置依据'])

    def test_old_machine_event_beyond_final_sequence_rejects_handover(self):
        payload = {
            'checkpoints': [{'stream': 'A', 'machine_id': 'OLD', 'sequence': 4}],
            'snapshot': [],
            # seq6 在末号 5 之外，且 seq5 缺位：旧机不可能再走到末号。
            'events': [
                dict(batch=1, stream='A', machine_id='OLD', sequence=6, event_id='E-6',
                     sign_id='A-1', operation='put', content='超末号｜1元'),
            ],
            'handovers': [{'batch': 1, 'stream': 'A', 'old_machine': 'OLD',
                           'new_machine': 'NEW', 'last_sequence': 5}],
        }
        report = solve_with(FakeStore(), payload)
        note = section(report, '换机交接单处置')[0]
        self.assertEqual(note['处置状态'], '已退回')
        self.assertIn('超过末号', note['处置依据'])
        offsets = section(report, '分区位点与交接状态')[0]
        self.assertEqual(offsets['在用机号'], 'OLD')
        # 超末号事件保持暂缓，不会被错误放行。
        self.assertEqual(section(report, '事件接收与处置')[0]['状态'], '暂缓')

    def test_consuming_past_final_sequence_rejects_handover(self):
        payload = {
            'checkpoints': [{'stream': 'A', 'machine_id': 'OLD', 'sequence': 4}],
            'snapshot': [],
            'events': [
                dict(batch=1, stream='A', machine_id='OLD', sequence=5, event_id='E-5',
                     sign_id='A-1', operation='put', content='五号｜1元'),
                dict(batch=1, stream='A', machine_id='OLD', sequence=6, event_id='E-6',
                     sign_id='A-2', operation='put', content='六号｜1元'),
            ],
            'handovers': [{'batch': 1, 'stream': 'A', 'old_machine': 'OLD',
                           'new_machine': 'NEW', 'last_sequence': 5}],
        }
        report = solve_with(FakeStore(), payload)
        note = section(report, '换机交接单处置')[0]
        self.assertEqual(note['处置状态'], '已退回')
        self.assertEqual(section(report, '分区位点与交接状态')[0]['在用机号'], 'OLD')

    def test_second_handover_after_switch_is_allowed(self):
        payload = self._base_payload(
            {'batch': 1, 'stream': 'A', 'old_machine': 'OLD',
             'new_machine': 'NEW', 'last_sequence': 5})
        payload['events'] = [
            dict(batch=2, stream='A', machine_id='NEW', sequence=1, event_id='E-1',
                 sign_id='A-9', operation='put', content='二手机｜1元'),
        ]
        payload['handovers'].append(
            {'batch': 2, 'stream': 'A', 'old_machine': 'NEW',
             'new_machine': 'NEWEST', 'last_sequence': 1})
        report = solve_with(FakeStore(), payload)
        notes = section(report, '换机交接单处置')
        self.assertEqual([row['处置状态'] for row in notes], ['已切换', '已切换'])
        offsets = section(report, '分区位点与交接状态')[0]
        self.assertEqual(offsets['在用机号'], 'NEWEST')


class ValidationTests(unittest.TestCase):
    def test_machine_identifier_required_on_checkpoint(self):
        payload = dict(domain.SPEC['sample'])
        payload['checkpoints'] = [{'stream': 'NORTH', 'sequence': 12}]
        with self.assertRaisesRegex(ValueError, '管理台机号'):
            domain.validate(payload)

    def test_snapshot_machine_must_match_checkpoint(self):
        payload = dict(domain.SPEC['sample'])
        payload['snapshot'] = [dict(payload['snapshot'][0], machine_id='M-OTHER')]
        with self.assertRaisesRegex(ValueError, '来源机号'):
            domain.validate(payload)

    def test_handover_requires_registered_stream(self):
        payload = dict(domain.SPEC['sample'])
        payload['handovers'] = [dict(payload['handovers'][0], stream='EAST')]
        with self.assertRaisesRegex(ValueError, '缺少起始位点'):
            domain.validate(payload)

    def test_handover_rejects_same_old_and_new_machine(self):
        payload = dict(domain.SPEC['sample'])
        payload['handovers'] = [dict(payload['handovers'][0], new_machine='M-W1')]
        with self.assertRaisesRegex(ValueError, '新旧机号不能相同'):
            domain.validate(payload)


if __name__ == '__main__':
    unittest.main()
