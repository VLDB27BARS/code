"""Static model versus exhaustive small-instance oracle and boundary checks."""
import contextlib
import csv
from fractions import Fraction
import itertools
import io
from pathlib import Path
import random
import sys
import tempfile
import unittest
from unittest.mock import patch

sys.path.insert(0,str(Path(__file__).resolve().parents[1]/'tools'))
from cooperative_planner import best_axis,plan,read_bandwidth


class StaticPlannerTest(unittest.TestCase):
    def setUp(self):
        self.config=dict(coding=dict(k1=4,m1=2,k2=2,m2=1,chunk_bytes=64*4096),
                         grouping=dict(value_bytes=4096),nodes=[dict(id=i,host='127.0.0.1') for i in range(8)])
        self.blocks=[dict(node=0,row=0,column=0,role='DATA',sequence=1,state='COMMITTED',id='a'*32)]
        self.blocks += [dict(node=i,row=0,column=i,role='DATA') for i in range(1,6)]
        self.blocks += [dict(node=i,row=i-5,column=0,role='DATA') for i in (6,7)]
        self.target=self.blocks[0]
        values=[1000,1000,900,800,700,600,300,400]
        self.snapshot=dict(path='/explicit/profile.csv',sha256='a'*64,load_ms=0,
                           rates={i:dict(up_mbps=n,down_mbps=n) for i,n in enumerate(values)})

    def test_document_example_and_exact_floor(self):
        branches,record=plan(self.config,self.blocks,self.target,self.snapshot)
        self.assertEqual([b['objects'] for b in branches],[33,31])
        self.assertEqual([b['decoder'] for b in branches],[1,6])
        self.assertEqual([[h['node'] for h in b['helpers']] for b in branches],[[1,2,3,4],[6,7]])
        self.assertEqual(record['branches'][0]['capacity_fraction'],[1000,3])
        self.assertEqual(record['rounding'],'floor-row-column-remainder')
        self.assertAlmostEqual(record['predicted_network_ms'],31*4096*8/300000)

    def test_candidate_choice_matches_exhaustive_oracle(self):
        rng=random.Random(42);candidates=self.blocks[1:6]
        for _ in range(30):
            rates={b['node']:dict(up_mbps=rng.randint(1,1000),down_mbps=rng.randint(1,1000)) for b in candidates}
            expected=max(min(Fraction(rates[a['node']]['up_mbps']),Fraction(rates[a['node']]['down_mbps'],3),
                             *(Fraction(rates[h['node']]['up_mbps']) for h in helpers))
                         for a in candidates for helpers in itertools.combinations([h for h in candidates if h is not a],3))
            selected=best_axis(candidates,4,rates)
            self.assertEqual(selected['capacity'],expected)

    def test_zero_share_and_missing_axis(self):
        for node in range(1,6):self.snapshot['rates'][node]=dict(up_mbps=1,down_mbps=1)
        for node in (6,7):self.snapshot['rates'][node]=dict(up_mbps=1000,down_mbps=1000)
        branches,_=plan(self.config,self.blocks,self.target,self.snapshot)
        self.assertEqual([b['objects'] for b in branches],[0,64])
        self.assertIsNone(branches[0]['decoder']);self.assertEqual(branches[0]['helpers'],[])
        branches,_=plan(self.config,self.blocks[:6],self.target,self.snapshot)
        self.assertEqual([b['objects'] for b in branches],[64,0])
        with self.assertRaises(ValueError):plan(self.config,self.blocks[:1],self.target,self.snapshot)

    def test_target_downlink_and_one_local_helper(self):
        self.snapshot['rates'][0]['down_mbps']=1
        _,record=plan(self.config,self.blocks,self.target,self.snapshot)
        self.assertAlmostEqual(record['predicted_network_ms'],64*4096*8/1000)
        candidate=best_axis(self.blocks[1:6],1,self.snapshot['rates'])
        self.assertEqual(candidate['capacity'],1000);self.assertEqual(len(candidate['helpers']),1)

    def test_csv_validation_and_snapshot_is_frozen(self):
        with tempfile.TemporaryDirectory() as folder:
            path=Path(folder)/'bandwidth.csv'
            def write(rows):
                with path.open('w',newline='') as f:
                    w=csv.writer(f);w.writerow(['host','node_id','up_mbps','down_mbps']);w.writerows(rows)
            rows=[['127.0.0.1',i,100,200] for i in range(8)]
            write(rows);snapshot=read_bandwidth(path,self.config)
            write([['127.0.0.1',i,300,400] for i in range(8)])
            self.assertEqual(snapshot['rates'][0]['up_mbps'],100)
            for invalid in (rows[:-1],rows+[rows[0]],[['wrong-host',*rows[0][1:]],*rows[1:]],
                            [['127.0.0.1',0,0,200],*rows[1:]], [['127.0.0.1',0,'nan',200],*rows[1:]]):
                write(invalid)
                with self.assertRaises(ValueError):read_bandwidth(path,self.config)

    def test_saturated_target_activates_one_complete_stream(self):
        self.snapshot['rates'][0]['down_mbps'] = 100
        branches, record = plan(self.config, self.blocks, self.target, self.snapshot)
        self.assertEqual([b['objects'] for b in branches], [0, 64])
        self.assertEqual(record['selection_reason'], 'single_axis_saturates_target_downlink')
        self.assertEqual(sum(b['length_bytes'] for b in branches), self.config['coding']['chunk_bytes'])


if __name__=='__main__':unittest.main(verbosity=2)
