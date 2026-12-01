"""Validate the shipped local topology and preserved bandwidth profiles."""
import json
from pathlib import Path
import sys
import unittest
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / 'tools'))
from local_cluster import validate_local
from local_workers import validate_map, worker_map
from cooperative_planner import read_bandwidth
import local_cluster


class LocalConfigTests(unittest.TestCase):
    def setUp(self):
        self.config = json.loads((ROOT / 'configs/local.json').read_text())

    def test_topology_and_worker_ports(self):
        validate_local(self.config)
        self.assertEqual([n['id'] for n in self.config['nodes']], list(range(36)))
        settings = worker_map(self.config)
        validate_map(self.config, settings)
        self.assertEqual([n['port'] for n in settings['workers']], list(range(13111, 13147)))

    def test_final_profiles(self):
        directory = ROOT / 'configs/bandwidth'
        self.assertEqual({p.name for p in directory.iterdir()}, {'4x.csv', '8x.csv', '10x.csv'})
        for tag, minimum in [('4x', 250), ('8x', 125), ('10x', 100)]:
            snapshot = read_bandwidth(directory / (tag + '.csv'), self.config)
            values = [v for rate in snapshot['rates'].values()
                      for name, v in rate.items() if name in ('up_mbps', 'down_mbps')]
            self.assertEqual(len(snapshot['rates']), 36)
            self.assertEqual(min(values), minimum)
            self.assertEqual(max(values), 1000)

    def test_nonlocal_address_rejected(self):
        self.config['nodes'][0]['host'] = '192.0.2.1'
        with self.assertRaises(ValueError):
            validate_local(self.config)

    def test_duplicate_port_rejected(self):
        self.config['nodes'][1]['memcached_port'] = self.config['nodes'][0]['memcached_port']
        with self.assertRaises(ValueError):
            validate_local(self.config)

    def test_initialization_creates_only_backup_schema(self):
        with patch('local_cluster.mysql_environment', return_value={}), \
             patch('local_cluster.command') as execute:
            local_cluster.initialize_schema(ROOT / 'configs/local.json')
        commands = [call.args[1] for call in execute.call_args_list]
        self.assertEqual(commands, ['init-backup'])

    def test_repair_services_start_without_database(self):
        with patch('local_encoding_cluster.start') as caches, \
             patch('local_mysql.start') as database, \
             patch('local_cluster.initialize_schema') as schema:
            local_cluster.start(ROOT / 'configs/local.json', self.config)
        caches.assert_called_once_with(self.config)
        database.assert_not_called()
        schema.assert_not_called()


if __name__ == '__main__':
    unittest.main()
