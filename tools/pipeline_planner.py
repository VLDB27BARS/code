"""Static ECPipe chains: each helper forwards one stream; target downlink shared."""
from fractions import Fraction
import time
from cooperative_planner import read_bandwidth,allocate_branches


def best_axis(candidates,required,rates):
    if len({b['node'] for b in candidates})!=len(candidates):
        raise ValueError('同轴候选节点重复')
    if len(candidates)<required:return None
    # The entry needs upload only. Every remaining helper needs both upload
    # and download, which operate in full duplex as in the existing ECPipe.
    ordered=sorted(candidates,key=lambda b:(-min(rates[b['node']]['up_mbps'],rates[b['node']]['down_mbps']),b['node']))
    best=None
    for entry in sorted(candidates,key=lambda b:b['node']):
        others=[h for h in ordered if h['node']!=entry['node']][:required-1]
        capacity=Fraction(min([rates[entry['node']]['up_mbps'],
            *[min(rates[h['node']]['up_mbps'],rates[h['node']]['down_mbps']) for h in others]]))
        if best is None or capacity>best['capacity']:
            best=dict(decoder=entry['node'],helpers=[entry,*others],capacity=capacity,candidates=len(candidates))
    return best


def plan(config,blocks,target,snapshot):
    started=time.perf_counter_ns();choices=[]
    for axis,required in [('row',config['coding']['k1']),('column',config['coding']['k2'])]:
        candidates=[b for b in blocks if b['node']!=target['node'] and b[axis]==target[axis]]
        choices.append(best_axis(candidates,required,snapshot['rates']))
    down=snapshot['rates'][target['node']]['down_mbps']
    available=[i for i,choice in enumerate(choices) if choice is not None]
    saturated=[i for i in available if choices[i]['capacity']>=down]
    selected=None;reason='both_below_target_downlink'
    if saturated:
        # Equal steady-state target throughput: use fewer helper hops, then
        # ROW as a deterministic tie-break. Do not start a redundant branch.
        selected=min(saturated,key=lambda i:(len(choices[i]['helpers']),i))
        reason='single_axis_saturates_target_downlink'
    elif len(available)==1:
        selected=available[0];reason='only_one_axis_available'
    effective=choices if selected is None else [choice if i==selected else None for i,choice in enumerate(choices)]
    branches,record=allocate_branches(config,target,snapshot,effective,started,'static-ecpipe-independent-instances-v2')
    # Preserve both evaluated capacities even when only one chain is executed.
    record['axis_candidates']=[]
    for axis,choice,summary in zip(('row','column'),choices,record['branches']):
        capacity=choice['capacity'] if choice else Fraction(0)
        summary.update(capacity_mbps=float(capacity),capacity_fraction=[capacity.numerator,capacity.denominator],
                       candidates=choice['candidates'] if choice else 0)
        record['axis_candidates'].append(dict(axis=axis,capacity_mbps=float(capacity),
            capacity_fraction=[capacity.numerator,capacity.denominator],
            helpers=[h['node'] for h in choice['helpers']] if choice else [],
            decoder=choice['decoder'] if choice else None))
    active=[branch for branch in branches if branch['objects']]
    if len(active)==1 and selected is None:reason='whole_object_rounding_leaves_one_axis'
    execution_axis=active[0]['axis'] if len(active)==1 else 'both'
    record.update(requested_axis='both',execution_axis=execution_axis,
        execution_mode='DUAL_PIPELINE' if execution_axis=='both' else 'PIPELINE',selection_reason=reason,
        single_axis_tie_break='fewest helpers, then row',decision_ms=(time.perf_counter_ns()-started)/1e6)
    record['chain_order']='entry then descending min(upload,download), ties by node ID'
    return branches,record
