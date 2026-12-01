"""Verify the public six-method entry preserves helper sets and block ranges."""
import copy
import io
import json
from fractions import Fraction
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / 'tools'))
from run_repair import (METHODS, environment, metadata, plan_job, select_target,
                        select_instance_targets, repair_one, recover_fallback)


def fixture():
    config = dict(coding=dict(k1=4, m1=2, k2=2, m2=2, chunk_bytes=1024 * 1024),
                  grouping=dict(value_bytes=1024), nodes=[])
    blocks = []
    for row in range(4):
        for column in range(6 if row < 2 else 4):
            node = len(blocks)
            role = 'DATA' if row < 2 and column < 4 else 'ROW_PARITY' if row < 2 else 'COLUMN_PARITY'
            blocks.append(dict(row=row, column=column, role=role, node=node, node_id=node, chunk_id=f'{node:032x}'))
            config['nodes'].append(dict(id=node, host='127.0.0.1'))
    rates = {b['node']: dict(up_mbps=250 + 25 * b['node'], down_mbps=1000 - 20 * b['node']) for b in blocks}
    snapshot = dict(path='test.csv', sha256='0' * 64, load_ms=0, rates=rates)
    return config, blocks, blocks[0], snapshot


class RepairEntryTests(unittest.TestCase):
    def test_all_six_methods_have_valid_helper_sets(self):
        config, blocks, target, snapshot = fixture()
        for method in METHODS:
            with self.subTest(method=method):
                job, decision = plan_job(config, blocks, target, method, snapshot)
                self.assertEqual((job['--row'], job['--column']), ('0', '0'))
                axes = ('row', 'column') if job['--axis'] == 'BOTH' else (job['--axis'].lower(),)
                covered = 0
                for axis in axes:
                    if job['--axis'] == 'BOTH':
                        count = int(job[f'--{axis}-objects'])
                        covered += count
                        if not count:
                            continue
                        names = job[f'--{axis}-helper-nodes']
                    else:
                        covered = config['coding']['chunk_bytes'] // config['grouping']['value_bytes']
                        names = job['--helper-nodes']
                    ids = list(map(int, names.split(',')))
                    required = config['coding']['k1' if axis == 'row' else 'k2']
                    self.assertEqual(len(ids), required)
                    self.assertEqual(len(set(ids)), required)
                    self.assertNotIn(target['node'], ids)
                    self.assertTrue(all(blocks[node][axis] == target[axis] for node in ids))
                self.assertEqual(covered, 1024)
                self.assertEqual(decision is not None, method.endswith('BARS'))
                if method.startswith('PR-'):
                    self.assertEqual(job['--packet-bytes'], '16384')

    def test_baselines_do_not_change_helpers_with_bandwidth(self):
        config, blocks, target, snapshot = fixture()
        other = copy.deepcopy(snapshot)
        for rate in other['rates'].values():
            rate.update(up_mbps=100, down_mbps=100)
        for method in ('CR-Intra', 'CR-Cross', 'PR-Intra', 'PR-Cross'):
            first, _ = plan_job(config, blocks, target, method, snapshot)
            second, _ = plan_job(config, blocks, target, method, other)
            first.pop('--request-id')
            second.pop('--request-id')
            self.assertEqual(first, second)

    def test_target_selection_rejects_parity_and_partial_coordinates(self):
        _, blocks, _, _ = fixture()
        groups = [dict(stripe_id='a' * 32, blocks=blocks)]
        _, _, target = select_target(groups)
        self.assertEqual(target['role'], 'DATA')
        with self.assertRaises(ValueError):
            select_target(groups, row=0)
        with self.assertRaises(ValueError):
            select_target(groups, row=0, column=4)

    def test_pipeline_uses_one_level_when_it_saturates_target(self):
        config, blocks, target, snapshot = fixture()
        snapshot['rates'][target['node']]['down_mbps'] = 1
        job, decision = plan_job(config, blocks, target, 'PR-BARS', snapshot)
        self.assertEqual(job['--mode'], 'PIPELINE')
        self.assertIn(job['--axis'], ('ROW', 'COLUMN'))
        self.assertEqual(decision['selection_reason'], 'single_axis_saturates_target_downlink')

    def test_metadata_uses_only_local_reader(self):
        groups = dict(stripes=[dict(stripe_id='a' * 32, sequence=1, state='COMMITTED')])
        chunks = dict(chunks=[dict(chunk_id='b' * 32)])
        with patch('run_repair.native', side_effect=[groups, chunks]) as execute:
            result, indexed = metadata(Path('local.json'), {})
        self.assertEqual(result, groups['stripes'])
        self.assertEqual(indexed, {'b' * 32: chunks['chunks'][0]})
        self.assertEqual([call.args[:2] for call in execute.call_args_list],
                         [('hrkv-metadata', 'stripes'), ('hrkv-metadata', 'chunks')])

    def test_environment_needs_no_mysql_config_or_credentials(self):
        with patch.dict('os.environ', {}, clear=True):
            env = environment({})
        self.assertFalse(any('MYSQL' in key for key in env))

    def test_instance_selection_includes_only_target_data_blocks(self):
        _, blocks, target, _ = fixture()
        groups = [dict(stripe_id='a' * 32, blocks=blocks),
                  dict(stripe_id='b' * 32, blocks=blocks)]
        selected = select_instance_targets(groups, target['node'])
        self.assertEqual([stripe for stripe, _, _ in selected], ['a' * 32, 'b' * 32])
        self.assertTrue(all(block['role'] == 'DATA' and block['node'] == target['node']
                            for _, _, block in selected))
        with self.assertRaises(ValueError):
            select_instance_targets(groups, 99)

    def run_one(self, response, fallback=None, planning_error=None):
        config, blocks, target, snapshot = fixture()
        process = type('Process', (), {'stdin': io.StringIO()})()
        with patch('run_repair.plan_job', side_effect=planning_error,
                   return_value=({'--mode': 'DIRECT'}, None)), \
             patch('run_repair.receive', return_value=response), \
             patch('run_repair.recover_fallback', return_value=fallback) as recover, \
             patch('run_repair.time.monotonic_ns', side_effect=[100, 300]):
            report, acknowledged = repair_one(process, Path('local.json'), config,
                {'repair_timeout_ms': 60000}, {'FOREGROUND': 'unchanged'}, 'a' * 32,
                blocks, target, 'CR-Intra', snapshot, 'test-clock')
        return report, acknowledged, process.stdin.getvalue(), recover

    def test_successful_ec_never_invokes_fallback(self):
        response = dict(code=0, status='OK', writeback_verified=True,
                        timing=dict(set_complete_received_ns=200, clock_domain='test-clock'))
        report, acknowledged, sent, recover = self.run_one(response)
        recover.assert_not_called()
        self.assertFalse(report['fallback_used'])
        self.assertEqual((report['recovery_source'], acknowledged), ('EC', 200))
        self.assertIn('DIRECT', sent)

    def test_ec_failure_routes_to_explicit_fallback_and_marks_result(self):
        response = dict(code=1, status='BACKEND_UNAVAILABLE', error='HELPERS_UNAVAILABLE')
        fallback = dict(status='OK', fallback_used=True, recovery_source='MYSQL_FALLBACK',
                        set_complete_received_ns=250, clock_domain='test-clock')
        report, acknowledged, _, recover = self.run_one(response, fallback)
        recover.assert_called_once()
        self.assertTrue(report['fallback_used'])
        self.assertEqual((report['recovery_source'], acknowledged), ('MYSQL_FALLBACK', 250))
        self.assertEqual(report['ec_attempt'], response)

    def test_planning_failure_uses_fallback_without_dispatching_bad_job(self):
        fallback = dict(status='OK', fallback_used=True, recovery_source='EC_FALLBACK',
                        set_complete_received_ns=250, clock_domain='test-clock')
        report, _, sent, recover = self.run_one(None, fallback, ValueError('No feasible helpers'))
        recover.assert_called_once()
        self.assertEqual(sent, '')
        self.assertEqual(report['recovery_source'], 'EC_FALLBACK')
        self.assertNotIn('ec_attempt', report)

    def test_backup_credentials_are_scoped_to_fallback_process(self):
        config, _, target, _ = fixture()
        config['mysql'] = dict(username_env='TEST_SQL_USER', password_env='TEST_SQL_PASSWORD')
        report = dict(status='OK', fallback_used=True, recovery_source='MYSQL_FALLBACK',
                      restored_bytes=config['coding']['chunk_bytes'])
        completed = type('Result', (), {'returncode': 0, 'stdout': json.dumps(report), 'stderr': ''})()
        original_env = {'FOREGROUND': 'unchanged'}
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            credentials = root / 'runtime/local-mysql/credentials.json'
            credentials.parent.mkdir(parents=True)
            credentials.write_text(json.dumps(dict(username='backup-user', password='private-value')))
            with patch('run_repair.ROOT', root), patch('run_repair.subprocess.run', return_value=completed) as execute:
                self.assertEqual(recover_fallback(Path('local.json'), config,
                    {'repair_timeout_ms': 60000}, original_env, 'a' * 32, target), report)
        self.assertEqual(original_env, {'FOREGROUND': 'unchanged'})
        self.assertEqual(execute.call_args.kwargs['env']['TEST_SQL_USER'], 'backup-user')
        self.assertEqual(execute.call_args.kwargs['env']['TEST_SQL_PASSWORD'], 'private-value')
        self.assertIn('--stripe-id', execute.call_args.args[0])


if __name__ == '__main__':
    unittest.main()
