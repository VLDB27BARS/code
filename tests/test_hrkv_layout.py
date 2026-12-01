#!/usr/bin/env python3
"""Regressions for DATA-only cross-stripe encoding and legacy compatibility."""
import argparse
import base64
import copy
import hashlib
import itertools
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / 'tools'))
from codec_client import CodecClient, decode_request
from codec_reference import encode, profile_digest
from coding_layout import block_count, block_index, coordinates, codec_parameters

PROFILES = ((2,1,2,1), (4,2,2,1), (4,2,4,2), (8,4,2,1),
            (2,2,2,1), (2,1,2,2), (2,2,2,2), (6,3,2,1), (6,3,2,2))
OPTIONS = None


def parameters(profile=(4,2,2,1), length=65, legacy=False):
    result = dict(zip(('k1', 'm1', 'k2', 'm2'), profile))
    result['chunk_bytes'] = length
    if not legacy:
        result['layout'] = 'hierarchical_data_only_v1'
    return result


def fixture(p):
    return [hashlib.shake_256(f'hrkv-regression-{i}'.encode()).digest(p['chunk_bytes'])
            for i in range(p['k1'] * p['k2'])]


def encoded(client, p):
    result = client.checked(dict(op='ENCODE', parameters=p,
                                data_chunks_b64=[base64.b64encode(value).decode() for value in fixture(p)]))
    return result, [base64.b64decode(block['value_b64']) for block in result['blocks']]


class HierarchicalLayoutTests(unittest.TestCase):
    def test_encoding_all_profiles_and_legacy_shared_bytes(self):
        with CodecClient(OPTIONS.binary) as client:
            for profile in PROFILES:
                for length in (1, 65, 256):
                    with self.subTest(profile=profile, length=length):
                        p = parameters(profile, length)
                        result, values = encoded(client, p)
                        self.assertEqual(values, encode(fixture(p), p))
                        self.assertEqual(len(values), block_count(p))
                        self.assertEqual([(b['coordinate']['row'], b['coordinate']['column']) for b in result['blocks']], coordinates(p))
                        self.assertEqual([b['full_index'] for b in result['blocks']], list(range(len(values))))
                        self.assertNotIn('CROSS_PARITY', [b['role'] for b in result['blocks']])
                        legacy = parameters(profile, length, legacy=True)
                        old_result, old_values = encoded(client, legacy)
                        self.assertEqual(old_values, encode(fixture(legacy), legacy))
                        old_by_coordinate = dict(zip(coordinates(legacy), old_values))
                        self.assertEqual(values, [old_by_coordinate[c] for c in coordinates(p)])
                        self.assertNotEqual(result['codec_profile_sha256'], old_result['codec_profile_sha256'])

    def test_data_repair_both_axes_and_disjoint_ranges(self):
        with CodecClient(OPTIONS.binary) as client:
            for profile in PROFILES:
                p = parameters(profile)
                _, values = encoded(client, p)
                for r in range(p['k2']):
                    for c in range(p['k1']):
                        target = dict(row=r, column=c)
                        survivors = list(values)
                        survivors[block_index(p, target)] = b''
                        selected = {}
                        for axis, k, m, position in (('ROW', p['k1'], p['m1'], c), ('COLUMN', p['k2'], p['m2'], r)):
                            indices = [i for i in range(k+m) if i != position]
                            for combination in itertools.combinations(indices, k):
                                helpers = [dict(row=r, column=i) if axis == 'ROW' else dict(row=i, column=c)
                                           for i in reversed(combination)]
                                result = client.checked(decode_request(p, axis, target, helpers, survivors, 7, 31))
                                self.assertEqual(base64.b64decode(result['value_b64']), values[block_index(p, target)][7:38])
                                selected[axis] = helpers
                        first = client.checked(decode_request(p, 'ROW', target, selected['ROW'], survivors, 0, 17))
                        second = client.checked(decode_request(p, 'COLUMN', target, selected['COLUMN'], survivors, 17, 48))
                        self.assertEqual(base64.b64decode(first['value_b64']) + base64.b64decode(second['value_b64']), values[block_index(p, target)])

    def test_removed_corners_and_unprotected_parity_axes_rejected(self):
        p = parameters()
        with CodecClient(OPTIONS.binary) as client:
            for axis, target, helpers in (
                ('ROW', dict(row=2, column=4), [dict(row=2,column=i) for i in range(4)]),
                ('ROW', dict(row=2, column=0), [dict(row=2,column=i) for i in range(1,5)]),
                ('COLUMN', dict(row=0, column=4), [dict(row=i,column=4) for i in (1,2)]),
                ('COLUMN', dict(row=0, column=0), [dict(row=1,column=0), dict(row=2,column=4)]),
            ):
                result = client.request(dict(op='PLAN', parameters=p, stripe_generation=1, axis=axis,
                                             target=target, offset_bytes=0, length_bytes=65, helpers=helpers))
                self.assertNotEqual(result['status'], 'OK')

    def test_parity_repair_on_its_protected_axis(self):
        p = parameters((4,2,2,2))
        with CodecClient(OPTIONS.binary) as client:
            _, values = encoded(client, p)
            for axis, target, helpers in (
                ('ROW', dict(row=0,column=4), [dict(row=0,column=i) for i in range(4)]),
                ('COLUMN', dict(row=3,column=0), [dict(row=i,column=0) for i in range(2)]),
            ):
                result = client.checked(decode_request(p,axis,target,helpers,values,0,65))
                self.assertEqual(base64.b64decode(result['value_b64']),values[block_index(p,target)])

    def test_profile_cache_separates_layouts(self):
        with CodecClient(OPTIONS.binary) as client:
            for legacy in (True, False, True, False):
                p = parameters(legacy=legacy)
                result = client.checked(dict(op='PROFILE', parameters=p))
                self.assertEqual(result['codec_profile_sha256'], profile_digest(p))
                self.assertEqual(result['codec_profile_id'], 'hrkv-coding-rs-gf8-v1' if legacy else 'hrkv-rs-gf8-data-only-v1')
            invalid = parameters()
            invalid['layout'] = 'unknown'
            self.assertNotEqual(client.request(dict(op='PROFILE', parameters=invalid))['status'], 'OK')

    def test_large_block_encoding(self):
        p = parameters(length=512*1024)
        with CodecClient(OPTIONS.binary) as client:
            result, values = encoded(client, p)
            self.assertEqual(len(values), 16)
            self.assertEqual(values, encode(fixture(p), p))

    def test_configuration_uses_compact_block_count(self):
        base = json.loads((ROOT/'configs/local.json').read_text())
        self.assertEqual(codec_parameters(base['coding'])['layout'], 'hierarchical_data_only_v1')
        for profile, active_count in (((4,2,2,1),16), ((4,2,4,2),32), ((6,3,2,2),30)):
            config = copy.deepcopy(base)
            config['nodes'] = config['nodes'][:active_count]
            config['coding'].update(dict(zip(('k1','m1','k2','m2'), profile)))
            config['coding'].update(chunk_bytes=1024, example_value_bytes=64, example_objects_per_chunk=16)
            config['grouping']['value_bytes']=64
            config['objects']['max_value_bytes']=64
            with tempfile.TemporaryDirectory() as folder:
                path = Path(folder)/'config.json'
                path.write_text(json.dumps(config))
                command = [str(OPTIONS.inspect_binary),'check-config','--config',str(path),'--project-root',str(ROOT)]
                good = subprocess.run(command,capture_output=True,text=True)
                self.assertEqual(good.returncode,0,good.stderr)
                config['nodes'].pop()
                path.write_text(json.dumps(config))
                bad = subprocess.run(command,capture_output=True,text=True)
                self.assertNotEqual(bad.returncode,0)

    def test_raw_encoder_both_layouts(self):
        if OPTIONS.raw_binary is None:
            self.skipTest('Raw wrapper is validated separately when supplied')
        for legacy in (True,False):
            p = parameters(legacy=legacy)
            layout = 'full_product_v1' if legacy else 'hierarchical_data_only_v1'
            result = subprocess.run([str(OPTIONS.raw_binary),'65',layout],input=b''.join(fixture(p)),capture_output=True,check=True)
            self.assertEqual(result.stdout[:32].hex(),profile_digest(p))
            self.assertEqual(result.stdout[32:],b''.join(encode(fixture(p),p)))


if __name__ == '__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument('--binary',type=Path,required=True)
    parser.add_argument('--inspect-binary',type=Path,required=True)
    parser.add_argument('--raw-binary',type=Path)
    OPTIONS, remaining = parser.parse_known_args()
    unittest.main(argv=[sys.argv[0],*remaining])
