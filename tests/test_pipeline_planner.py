"""ECPipe bottleneck planner against a small exhaustive ordered-chain oracle."""
import contextlib
from fractions import Fraction
import io
import itertools
import random
import sys
from pathlib import Path
import unittest
sys.path.insert(0,str(Path(__file__).resolve().parents[1]/'tools'))
from pipeline_planner import best_axis,plan
import test_cooperative_planner as fixtures


class PipelinePlannerTest(unittest.TestCase):
    def setUp(self):
        fixture=fixtures.StaticPlannerTest();fixture.setUp()
        self.config,self.blocks,self.target,self.snapshot=fixture.config,fixture.blocks,fixture.target,fixture.snapshot

    def test_homogeneous_saturated_target_uses_one_axis(self):
        for n in self.snapshot['rates']:self.snapshot['rates'][n]=dict(up_mbps=200,down_mbps=200)
        branches,record=plan(self.config,self.blocks,self.target,self.snapshot)
        self.assertEqual([b['objects'] for b in branches],[0,64])
        self.assertEqual([b['capacity_mbps'] for b in record['branches']],[200,200])
        self.assertEqual(record['model'],'static-ecpipe-independent-instances-v2')
        self.assertEqual(record['selection_reason'],'single_axis_saturates_target_downlink')
        self.snapshot['rates'][self.target['node']]['down_mbps']=400
        branches,record=plan(self.config,self.blocks,self.target,self.snapshot)
        self.assertEqual([b['objects'] for b in branches],[32,32])

    def test_chain_choice_matches_ordered_exhaustive_oracle(self):
        rng=random.Random(42);candidates=self.blocks[1:6]
        for _ in range(20):
            rates={b['node']:dict(up_mbps=rng.randint(1,1000),down_mbps=rng.randint(1,1000)) for b in candidates}
            oracle=max(min([rates[path[0]['node']]['up_mbps'],*[min(rates[h['node']]['up_mbps'],rates[h['node']]['down_mbps']) for h in path[1:]]])
                for path in itertools.permutations(candidates,4))
            chosen=best_axis(candidates,4,rates)
            self.assertEqual(chosen['capacity'],Fraction(oracle))
            self.assertEqual(chosen['decoder'],chosen['helpers'][0]['node'])

    def test_entry_download_is_unused_target_download_shared(self):
        rates={i:dict(up_mbps=500,down_mbps=500) for i in range(1,6)};rates[1]['down_mbps']=1
        result=best_axis(self.blocks[1:6],4,rates)
        self.assertEqual(result['decoder'],1);self.assertEqual(result['capacity'],500)
        self.snapshot['rates'][0]['down_mbps']=1
        _,record=plan(self.config,self.blocks,self.target,self.snapshot)
        self.assertAlmostEqual(record['predicted_network_ms'],64*4096*8/1000)

    def test_floor_zero_and_missing_axes(self):
        for n in self.snapshot['rates']:self.snapshot['rates'][n]=dict(up_mbps=1 if n<6 else 1000,down_mbps=1000)
        branches,_=plan(self.config,self.blocks,self.target,self.snapshot)
        self.assertEqual([b['objects'] for b in branches],[0,64]);self.assertEqual(branches[0]['helpers'],[])
        branches,_=plan(self.config,self.blocks[:6],self.target,self.snapshot)
        self.assertEqual([b['objects'] for b in branches],[64,0])
        with self.assertRaises(ValueError):plan(self.config,self.blocks[:1],self.target,self.snapshot)
        self.assertEqual(len(best_axis(self.blocks[1:6],1,self.snapshot['rates'])['helpers']),1)



if __name__=='__main__':unittest.main(verbosity=2)
