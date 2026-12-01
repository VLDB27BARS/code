"""Static aggregate planner: one explicit CSV snapshot, bounded axis candidates."""
import csv
from fractions import Fraction
import hashlib
import io
from pathlib import Path
import time


def read_bandwidth(path, config):
    started = time.perf_counter_ns()
    path = Path(path).expanduser().resolve()
    raw = path.read_bytes()
    if len(raw) > 1024 * 1024:
        raise ValueError('带宽表超过 1 MiB')
    reader = csv.DictReader(io.StringIO(raw.decode('utf-8-sig'), newline=''))
    if reader.fieldnames != ['host', 'node_id', 'up_mbps', 'down_mbps']:
        raise ValueError('带宽表表头应为 host,node_id,up_mbps,down_mbps')
    nodes = {n['id']: n for n in config['nodes']}
    rates = {}
    for row in reader:
        if None in row or any(v is None for v in row.values()):
            raise ValueError('带宽表字段数量不一致')
        fields = [row[name].strip() for name in ('node_id', 'up_mbps', 'down_mbps')]
        if any(not v.isascii() or not v.isdecimal() for v in fields):
            raise ValueError('节点 ID 与带宽必须为整数')
        node, up, down = map(int, fields)
        if node not in nodes or node in rates or row['host'].strip() != nodes[node]['host']:
            raise ValueError('带宽表节点重复、主机不匹配或不属于当前数据集')
        if not 1 <= up <= 9999999 or not 1 <= down <= 9999999:
            raise ValueError('实例上下行带宽必须为 1..9999999 Mbps')
        rates[node] = dict(up_mbps=up, down_mbps=down)
    if rates.keys() != nodes.keys():
        raise ValueError('带宽表必须覆盖当前数据集的全部节点')
    return dict(path=str(path), sha256=hashlib.sha256(raw).hexdigest(), rates=rates,
                load_ms=(time.perf_counter_ns()-started)/1e6)


def best_axis(candidates, required, rates):
    """Sort once, then score one top-upload set per possible aggregate."""
    if len({b['node'] for b in candidates}) != len(candidates):
        raise ValueError('同轴候选节点重复')
    if len(candidates) < required:
        return None
    ordered = sorted(candidates, key=lambda b: (-rates[b['node']]['up_mbps'], b['node']))
    best = None
    for aggregate in sorted(candidates, key=lambda b: b['node']):
        others = []
        if required > 1:
            for helper in ordered:
                if helper['node'] != aggregate['node']:
                    others.append(helper)
                    if len(others) == required-1:
                        break
        limits = [Fraction(rates[aggregate['node']]['up_mbps'])]
        if others:
            limits += [Fraction(rates[aggregate['node']]['down_mbps'], required-1),
                       Fraction(min(rates[h['node']]['up_mbps'] for h in others))]
        capacity = min(limits)
        if best is None or capacity > best['capacity']:
            best = dict(decoder=aggregate['node'], helpers=[aggregate, *others], capacity=capacity,
                        candidates=len(candidates))
    return best


def plan(config, blocks, target, snapshot):
    started = time.perf_counter_ns()
    coding = config['coding']; rates = snapshot['rates']
    choices = []
    for axis, required in [('row', coding['k1']), ('column', coding['k2'])]:
        candidates = [b for b in blocks if b['node'] != target['node'] and
                      b[axis] == target[axis]]
        choices.append(best_axis(candidates, required, rates))
    down = rates[target['node']]['down_mbps']
    available = [i for i, choice in enumerate(choices) if choice is not None]
    saturated = [i for i in available if choices[i]['capacity'] >= down]
    selected = None
    reason = 'both_below_target_downlink'
    if saturated:
        selected = min(saturated, key=lambda i: (len(choices[i]['helpers']), i))
        reason = 'single_axis_saturates_target_downlink'
    elif len(available) == 1:
        selected = available[0]
        reason = 'only_one_axis_available'
    effective = choices if selected is None else [choice if i == selected else None
                                                for i, choice in enumerate(choices)]
    branches, record = allocate_branches(config,target,snapshot,effective,started,
                                        'static-independent-instances-v2')
    for summary, choice in zip(record['branches'], choices):
        summary['capacity_mbps'] = float(choice['capacity']) if choice else 0
    record['selection_reason'] = reason
    return branches, record


def allocate_branches(config,target,snapshot,choices,started,model):
    """Shared exact whole-object floor and target-download accounting."""
    coding=config['coding'];rates=snapshot['rates']
    row_rate, column_rate = [choice['capacity'] if choice else Fraction(0) for choice in choices]
    if row_rate + column_rate == 0:
        raise ValueError('行、列均没有足够的合法 helpers')
    count = coding['chunk_bytes']//config['grouping']['value_bytes']
    exact = count*row_rate/(row_rate+column_rate)
    row_objects = exact.numerator//exact.denominator
    counts = [row_objects, count-row_objects]
    branches = []; summaries = []; offset = 0
    for axis, choice, objects in zip(('row', 'column'), choices, counts):
        length = objects*config['grouping']['value_bytes']
        enabled = objects > 0
        branches.append(dict(axis=axis, objects=objects, offset_bytes=offset, length_bytes=length,
                             decoder=choice['decoder'] if enabled else None,
                             helpers=choice['helpers'] if enabled else []))
        capacity = choice['capacity'] if choice else Fraction(0)
        summaries.append(dict(axis=axis, objects=objects, enabled=enabled,
                              decoder=choice['decoder'] if enabled else None,
                              helpers=[b['node'] for b in choice['helpers']] if enabled else [],
                              capacity_mbps=float(capacity), capacity_fraction=[capacity.numerator, capacity.denominator],
                              candidates=choice['candidates'] if choice else 0))
        offset += length
    down = rates[target['node']]['down_mbps']
    seconds = [Fraction(coding['chunk_bytes']*8, down*1000000)]
    for branch, choice in zip(branches, choices):
        if branch['objects']:
            seconds.append(Fraction(branch['length_bytes']*8, 1000000)/choice['capacity'])
    return branches, dict(mode='auto', model=model,
        bandwidth_csv=snapshot['path'], bandwidth_sha256=snapshot['sha256'],
        bandwidth_snapshot=[dict(node_id=n['id'],host=n['host'],**rates[n['id']]) for n in config['nodes']],
        bandwidth_load_ms=snapshot['load_ms'], rounding='floor-row-column-remainder',
        branches=summaries, target_down_mbps=down, predicted_network_ms=float(max(seconds)*1000),
        decision_ms=(time.perf_counter_ns()-started)/1e6,
        note='网络模型不包含启动、缓存I/O、GF、写入及物理主机共享；不修改tc')
