#!/usr/bin/env python3
"""Simulate coral balancing a captured cluster and graph how full each OSD gets.

    ./simulate.py CAPTURE [-o report.html] [--max-backfills N] [--rate MIB_S]
                  [--interval S] [--max-days D] [--max-fill RATIO] [--title T] [-v]

CAPTURE is a .tar.gz or a directory holding osd_dump.json, pg_dump.json,
osd_crush_rule_dump.json and osd_crush_tree_shadow.json. coral plans and
applies the balance with its own code (plan_upmaps(), run_upmap_plan())
against SimCluster, a fake cluster with a simulated clock: PGs wait for
backfill reservations the way Ceph grants them, each backfill copies its
shard at --rate (varied by up to --jitter, so they don't all finish
together), targets fill up as it runs and its sources drop the shard when
it finishes. While it runs, a status line on stderr shows the simulated
time, backfills running and waiting, the PGs with upmaps and the upmap
mappings in them. The report is one HTML page with each device class's
OSD utilization over simulated time, backfill activity, and the upmap
counts.

Not simulated: client I/O and data growth, recovery of degraded PGs (every
PG is treated as active), peering delays, and OSDs sharing bandwidth.
"""

import argparse
import array
import bisect
import contextlib
import heapq
import html
import json
import logging
import math
import os
import random
import statistics
import sys
import tarfile
import threading
import time
import types
from collections import Counter

try:
    import rados  # noqa: F401
except ImportError:     # coral imports rados at the top; the simulation never uses it
    sys.modules['rados'] = types.ModuleType('rados')

import coral

MiB = 1024 ** 2
TiB = 1024 ** 4
CAPTURE_FILES = {
    'osd_dump': 'osd_dump.json',
    'pg_dump': 'pg_dump.json',
    'crush_rule_dump': 'osd_crush_rule_dump.json',
    'crush_tree': 'osd_crush_tree_shadow.json',
}
SAMPLE_CAP = 800        # samples kept while running (thinned in time as needed)
REPORT_POINTS = 400     # points per line in the report
EXTREME_LINES = 10      # fullest and emptiest OSDs drawn by default
STALL_ROUNDS = 3        # rounds with nothing running and nothing sent before giving up
AMP_RANGE = (0.8, 1.5)  # believable raw-to-logical ratios for an OSD's data
UPLOT_JS = 'https://cdn.jsdelivr.net/npm/uplot@1.6.30/dist/uPlot.iife.min.js'
UPLOT_CSS = 'https://cdn.jsdelivr.net/npm/uplot@1.6.30/dist/uPlot.min.css'


class SimulationLimit(Exception):
    """The simulated clock passed --max-days."""


class SimulationStalled(Exception):
    """Nothing is backfilling and coral sends nothing: no further progress."""


def load_capture(path):
    """{osd_dump, pg_dump, crush_rule_dump, crush_tree} from a capture .tar.gz or directory."""
    wanted = {name: key for key, name in CAPTURE_FILES.items()}
    capture = {}
    if os.path.isdir(path):
        for key, name in CAPTURE_FILES.items():
            if os.path.isfile(os.path.join(path, name)):
                with open(os.path.join(path, name)) as f:
                    capture[key] = json.load(f)
    else:
        with tarfile.open(path) as tar:
            for member in tar.getmembers():
                key = wanted.get(os.path.basename(member.name))
                if member.isfile() and key:
                    capture[key] = json.load(tar.extractfile(member))
    missing = set(CAPTURE_FILES) - set(capture)
    if missing:
        raise ValueError(f"{path}: missing {', '.join(CAPTURE_FILES[k] for k in sorted(missing))}")
    return capture


class SimCluster:
    """A fake rados cluster handle, with a simulated clock, built from a capture.

    Each PG keeps CRUSH's raw set (from the capture's up set and upmap items),
    its upmap items, its acting set and its shard size; its up set is always
    apply_upmap_items(raw, items). A PG whose up set differs from its acting
    set waits in a FIFO queue until its primary has a free local backfill
    slot and every OSD it moves to a free remote one (osd_max_backfills =
    max_backfills), then copies its shard at rate, scaled by a factor
    between 1 - jitter and 1 + jitter (seeded, so runs repeat). Targets
    fill up as it runs; when it finishes, the sources drop the shard and
    acting becomes up.

    query() answers coral's read-only mon commands with Python objects
    (simulate() routes coral.mon_json() to it); mon_command() takes coral's
    pg-upmap-items changes; sleep() advances the clock and records a sample.
    """

    def __init__(self, capture, max_backfills=1, rate=50 * MiB, max_seconds=30 * 86400, jitter=0.25, seed=1):
        osd_dump = capture['osd_dump']
        self.capture = capture
        self.osd_dump = osd_dump
        self.limit = max_backfills
        self.rate = rate
        self.jitter = jitter
        self.random = random.Random(seed)
        self.max_seconds = max_seconds
        self.now = 0.0
        self.lock = threading.Lock()
        self.in_osds = {o['osd'] for o in osd_dump['osds'] if o['in']}
        self.is_in = self.in_osds.__contains__

        profiles = osd_dump.get('erasure_code_profiles', {})
        divisor = {}        # pool -> what a shard is a fraction of the PG by (k for EC)
        replicated = set()
        for pool in osd_dump['pools']:
            if pool['type'] == 3:
                divisor[pool['pool']] = int(profiles[pool['erasure_code_profile']]['k'])
            else:
                divisor[pool['pool']] = 1
                replicated.add(pool['pool'])

        upmaps = {u['pgid']: [(m['from'], m['to']) for m in u['mappings']]
                  for u in osd_dump.get('pg_upmap_items', [])}
        self.pgs = {}
        for stat in capture['pg_dump']['pg_map']['pg_stats']:
            pgid = stat['pgid']
            pool_id = int(pgid.split('.')[0])
            if pool_id not in divisor:
                continue
            items = upmaps.get(pgid, [])
            num_bytes = stat['stat_sum']['num_bytes']
            self.pgs[pgid] = {
                'raw': coral.unapply_upmap_items(stat['up'], items, self.is_in),
                'items': list(items),
                'up': list(stat['up']),
                'acting': list(stat['acting']),
                'num_bytes': num_bytes,
                'shard': num_bytes / divisor[pool_id],
                'replica': pool_id in replicated,
            }
            # Ceph's choice of primary until the PG next changes, then the first acting OSD
            primary = stat.get('acting_primary')
            self.pgs[pgid]['primary'] = primary if primary is not None and primary >= 0 else \
                self.primary(self.pgs[pgid])

        # Raw usage per OSD: base + amp x the logical bytes of its shards.
        # BlueStore stores more than the PGs' logical bytes (allocation units,
        # EC padding, metadata), a few percent that varies by OSD, so amp is
        # each OSD's own kb_used / logical bytes: a shard that leaves takes its
        # share of that with it, and one that arrives costs what data costs
        # there. OSDs without data (or with a ratio that looks off) use the
        # cluster's ratio, and keep what they use now as base.
        self.logical = Counter()
        for pg in self.pgs.values():
            for osd_id in pg['acting']:
                if osd_id != coral.CRUSH_ITEM_NONE:
                    self.logical[osd_id] += pg['shard']
        self.size = {}
        raw_used = {}
        for stat in capture['pg_dump']['pg_map'].get('osd_stats', []):
            if stat.get('kb'):
                self.size[stat['osd']] = stat['kb'] * 1024
                if 'kb_used' in stat:
                    raw_used[stat['osd']] = stat['kb_used'] * 1024
        self.osd_ids = sorted(self.size)
        measured = [o for o in raw_used if self.logical[o] > 0]
        total_logical = sum(self.logical[o] for o in measured)
        cluster_amp = sum(raw_used[o] for o in measured) / total_logical if total_logical else 1.0
        if not AMP_RANGE[0] <= cluster_amp <= AMP_RANGE[1]:
            cluster_amp = 1.0
        self.amp = {}
        self.base = {}
        for osd_id in self.osd_ids:
            logical = self.logical[osd_id]
            if osd_id not in raw_used:
                # No raw usage reported: just the PGs' logical bytes
                self.amp[osd_id], self.base[osd_id] = 1.0, 0.0
                continue
            amp = raw_used[osd_id] / logical if logical else cluster_amp
            if not AMP_RANGE[0] <= amp <= AMP_RANGE[1]:
                amp = cluster_amp
            self.amp[osd_id] = amp
            self.base[osd_id] = max(0.0, raw_used[osd_id] - amp * logical)

        self.queue = {}         # pgid -> None, in arrival order (a FIFO with O(1) removal)
        self.running = {}       # pgid -> {start, end, targets, sources, primary, seq}
        self.ends = []          # heap of (end, seq, pgid); entries of cancelled jobs are skipped
        self.seq = 0
        self.local = Counter()
        self.remote = Counter()
        self.peak_local = Counter()
        self.peak_remote = Counter()
        self.moved = 0.0        # bytes written to backfill targets so far
        self.changes = 0        # upmap changes coral sent
        self.sent_since_sleep = 0
        self.idle_rounds = 0
        self.samples = Samples()
        self.progress = None    # called with each new Sample, if set
        self.upmaps = sum(1 for pg in self.pgs.values() if pg['items'])        # PGs with pg_upmap_items
        self.mappings = sum(len(pg['items']) for pg in self.pgs.values())     # from -> to pairs in them
        for pgid, pg in self.pgs.items():
            if pg['up'] != pg['acting']:
                self.queue[pgid] = None

    # -- the reservation and backfill model -------------------------------

    def moves(self, pg):
        """(targets, sources) of a PG's backfill: by position for EC shards,
        by membership for replicas."""
        none = coral.CRUSH_ITEM_NONE
        if pg['replica']:
            return ([o for o in pg['up'] if o not in pg['acting'] and o != none],
                    [o for o in pg['acting'] if o not in pg['up'] and o != none])
        pairs = [(u, a) for u, a in zip(pg['up'], pg['acting']) if u != a]
        return [u for u, _ in pairs if u != none], [a for _, a in pairs if a != none]

    @staticmethod
    def primary(pg):
        return next((o for o in pg['acting'] if o != coral.CRUSH_ITEM_NONE), None)

    def start_queued(self):
        """Start every queued backfill whose reservations are free, in queue order."""
        for pgid in list(self.queue):
            pg = self.pgs[pgid]
            targets, sources = self.moves(pg)
            if not targets:
                # Only the order changed (or a shard is gone): nothing to copy
                del self.queue[pgid]
                self.finish(pgid, targets, sources)
                continue
            primary = pg['primary']
            if primary is None:
                continue
            if self.local[primary] >= self.limit or any(self.remote[o] >= self.limit for o in targets):
                continue
            del self.queue[pgid]
            self.local[primary] += 1
            self.peak_local[primary] = max(self.peak_local[primary], self.local[primary])
            for osd_id in targets:
                self.remote[osd_id] += 1
                self.peak_remote[osd_id] = max(self.peak_remote[osd_id], self.remote[osd_id])
            speed = self.rate * (1 + self.random.uniform(-self.jitter, self.jitter))
            seconds = max(pg['shard'] / speed, 1.0)
            self.seq += 1
            self.running[pgid] = {'start': self.now, 'end': self.now + seconds, 'seq': self.seq,
                                  'targets': targets, 'sources': sources, 'primary': primary}
            heapq.heappush(self.ends, (self.now + seconds, self.seq, pgid))

    def release(self, pgid):
        job = self.running.pop(pgid)
        self.local[job['primary']] -= 1
        for osd_id in job['targets']:
            self.remote[osd_id] -= 1
        return job

    @property
    def used(self):
        """{osd: raw bytes used}, not counting backfills still running."""
        return {o: self.base[o] + self.amp[o] * self.logical[o] for o in self.osd_ids}

    def finish(self, pgid, targets, sources):
        pg = self.pgs[pgid]
        for osd_id in targets:
            self.logical[osd_id] += pg['shard']
            self.moved += pg['shard']
        for osd_id in sources:
            self.logical[osd_id] -= pg['shard']
        pg['acting'] = list(pg['up'])
        pg['primary'] = self.primary(pg)

    def next_end(self):
        """(end time, pgid) of the backfill that finishes first, or None."""
        while self.ends:
            end, seq, pgid = self.ends[0]
            job = self.running.get(pgid)
            if job is not None and job['seq'] == seq:
                return end, pgid
            heapq.heappop(self.ends)      # cancelled or restarted
        return None

    def advance(self, until):
        """Run the clock to until, finishing backfills (and starting queued
        ones in the slots they free) as their times come."""
        while True:
            first = self.next_end()
            if first is None or first[0] > until:
                break
            end, pgid = first
            heapq.heappop(self.ends)
            self.now = end
            job = self.release(pgid)
            self.finish(pgid, job['targets'], job['sources'])
            self.start_queued()
        self.now = until

    def utilization(self):
        """{osd: used fraction} now."""
        landing = Counter()
        for pgid, job in self.running.items():
            done = min(1.0, (self.now - job['start']) / (job['end'] - job['start']))
            for osd_id in job['targets']:
                landing[osd_id] += self.pgs[pgid]['shard'] * done
        return {o: (self.base[o] + self.amp[o] * (self.logical[o] + landing[o])) / self.size[o]
                for o in self.osd_ids}

    def record(self):
        util = self.utilization()
        landed = sum(self.pgs[g]['shard'] * len(j['targets']) *
                     min(1.0, (self.now - j['start']) / (j['end'] - j['start']))
                     for g, j in self.running.items())
        sample = Sample(
            t=self.now,
            util=array.array('H', (min(65535, round(util[o] * 1000)) for o in self.osd_ids)),
            backfilling=len(self.running),
            waiting=len(self.queue),
            moved=self.moved + landed,
            upmaps=self.upmaps,
            mappings=self.mappings,
        )
        self.samples.add(sample)
        if self.progress is not None:
            self.progress(sample)

    def settle(self):
        """Start the capture's own backfills at t=0, as Ceph would have."""
        with self.lock:
            self.start_queued()
            self.record()

    def sleep(self, seconds):
        """coral's sleep between rounds: advance the simulated clock.

        A round that sent nothing can't be followed by one that does until a
        backfill finishes (that's the only thing that settles a PG or frees a
        slot), so the clock jumps to the first round after the next one does.
        """
        with self.lock:
            self.start_queued()
            sent, self.sent_since_sleep = self.sent_since_sleep, 0
            until = self.now + seconds
            if not sent and self.running:
                next_end = self.next_end()[0]
                if next_end > until:
                    until = self.now + math.ceil((next_end - self.now) / seconds) * seconds
            if not sent and not self.running:
                self.idle_rounds += 1
                if self.idle_rounds >= STALL_ROUNDS:
                    raise SimulationStalled(
                        f"{len(self.queue)} PG(s) waiting, nothing backfilling, and coral sends no changes")
            else:
                self.idle_rounds = 0
            self.advance(until)
            self.record()
            if self.now >= self.max_seconds:
                raise SimulationLimit(f"stopped after {self.now / 86400:g} simulated days")

    def busy(self):
        return bool(self.running or self.queue)

    # -- the rados interface coral uses ------------------------------------

    def query(self, prefix, **args):
        """What coral.mon_json(self, prefix, **args) would return, as Python objects."""
        if prefix == 'osd dump':
            dump = dict(self.osd_dump)
            dump['flags'] = ''
            dump['flags_set'] = []
            dump['pg_upmap_items'] = [
                {'pgid': pgid, 'mappings': [{'from': f, 'to': t} for f, t in pg['items']]}
                for pgid, pg in self.pgs.items() if pg['items']]
            return dump
        if prefix == 'pg dump':
            def state(pgid):
                if pgid in self.running:
                    return 'active+remapped+backfilling'
                if pgid in self.queue:
                    return 'active+remapped+backfill_wait'
                return 'active+clean'
            util = self.utilization()
            return {'pg_map': {
                # coral copies the sets it keeps (parse_pg_info())
                'pg_stats': [{'pgid': pgid, 'up': pg['up'], 'acting': pg['acting'],
                              'acting_primary': pg['primary'], 'state': state(pgid),
                              'stat_sum': {'num_bytes': pg['num_bytes']}}
                             for pgid, pg in self.pgs.items()],
                'osd_stats': [{'osd': o, 'kb': self.size[o] // 1024, 'kb_used': int(util[o] * self.size[o]) // 1024}
                              for o in self.osd_ids],
            }}
        if prefix == 'osd crush tree':
            return self.capture['crush_tree']
        if prefix == 'osd crush rule dump':
            return self.capture['crush_rule_dump']
        if prefix == 'osd erasure-code-profile get':
            return self.osd_dump['erasure_code_profiles'][args['name']]
        if prefix == 'config dump':
            return []
        raise coral.CephCommandError(f"'ceph {prefix}' isn't simulated")

    def mon_command(self, cmd_json, inbuf, timeout=0):
        cmd = json.loads(cmd_json)
        prefix = cmd['prefix']
        if prefix in ('osd pg-upmap-items', 'osd rm-pg-upmap-items'):
            ids = cmd.get('id', [])
            self.set_items(cmd['pgid'], list(zip(ids[::2], ids[1::2])))
            return 0, b'', ''
        args = {k: v for k, v in cmd.items() if k not in ('prefix', 'format')}
        return 0, json.dumps(self.query(prefix, **args)).encode(), ''

    def mgr_command(self, cmd_json, inbuf, timeout=0):
        return 0, b'{"active": false}', ''

    def set_items(self, pgid, items):
        with self.lock:
            pg = self.pgs[pgid]
            self.upmaps += bool(items) - bool(pg['items'])
            self.mappings += len(items) - len(pg['items'])
            pg['items'] = items
            pg['up'] = coral.apply_upmap_items(pg['raw'], items, self.is_in)
            self.changes += 1
            self.sent_since_sleep += 1
            if pgid in self.running:
                # Ceph restarts a backfill whose target changes; what was copied is lost
                self.release(pgid)
            self.queue.pop(pgid, None)
            if pg['up'] != pg['acting']:
                self.queue[pgid] = None


class Sample:
    __slots__ = ('t', 'util', 'backfilling', 'waiting', 'moved', 'upmaps', 'mappings')

    def __init__(self, t, util, backfilling, waiting, moved, upmaps=0, mappings=0):
        self.t, self.util, self.backfilling, self.waiting, self.moved = t, util, backfilling, waiting, moved
        self.upmaps, self.mappings = upmaps, mappings


class Samples:
    """Samples over time, thinned as they come so at most SAMPLE_CAP are kept,
    evenly spread in time; the latest one is always kept."""

    def __init__(self, cap=SAMPLE_CAP):
        self.cap = cap
        self.kept = []
        self.spacing = 0.0
        self.latest = None

    def add(self, sample):
        previous, self.latest = self.latest, sample
        if previous is not None and (not self.kept or previous.t - self.kept[-1].t >= self.spacing):
            self.kept.append(previous)
        if len(self.kept) >= self.cap:
            self.spacing = max(self.spacing * 2, (self.kept[-1].t - self.kept[0].t) / (self.cap / 2))
            thinned = [self.kept[0]]
            for s in self.kept[1:]:
                if s.t - thinned[-1].t >= self.spacing:
                    thinned.append(s)
            self.kept = thinned

    def all(self):
        return self.kept + ([self.latest] if self.latest is not None else [])


def downsample(samples, points=REPORT_POINTS):
    """At most points samples, the ones nearest evenly spaced times, keeping the first and last."""
    if len(samples) <= points:
        return list(samples)
    times = [s.t for s in samples]
    t0, t1 = times[0], times[-1]
    picked = []
    for i in range(points):
        t = t0 + (t1 - t0) * i / (points - 1)
        j = bisect.bisect_left(times, t)
        if j > 0 and (j == len(times) or t - times[j - 1] <= times[j] - t):
            j -= 1
        if not picked or picked[-1] != j:
            picked.append(j)
    return [samples[j] for j in picked]


@contextlib.contextmanager
def simulated_mon(sim):
    """Route coral.mon_json() to sim.query() (no JSON round trip) while inside,
    and send upmap changes one at a time: with send_upmap_batch()'s threads,
    the order they reach the queue (and so the whole run) would vary."""
    original, concurrency = coral.mon_json, coral.SEND_CONCURRENCY

    def mon_json(cluster, prefix, **args):
        if cluster is sim:
            return sim.query(prefix, **args)
        return original(cluster, prefix, **args)
    coral.mon_json = mon_json
    coral.SEND_CONCURRENCY = 1
    try:
        yield
    finally:
        coral.mon_json, coral.SEND_CONCURRENCY = original, concurrency


def simulate(capture, max_backfills=1, rate=50 * MiB, interval=60, max_days=30, jitter=0.25, fill_limit=None,
             logger=None, progress=None):
    """Plan and apply coral's balance on a capture, the way run_coral() does with
    --apply, against SimCluster. progress, if given, is called with each Sample
    as it's recorded. Returns the result report() and render_html() take."""
    if logger is None:
        logger = logging.getLogger('coral.simulate')
        logger.addHandler(logging.NullHandler())
        logger.propagate = False
    sim = SimCluster(capture, max_backfills, rate, max_days * 86400, jitter)
    sim.progress = progress
    status = 'done'
    started = time.monotonic()
    with simulated_mon(sim):
        sim.settle()
        osd_dump = coral.get_osd_dump(sim)
        state = coral.get_cluster_state(sim, logger, osd_dump)
        # backfill_wait PGs are pinned where their data is first, as run_coral() does
        coral.pin_waiting_pgs(sim, state, False, logger)
        coral.calculate_usage(state, logger)
        meta = {o: (osd['device_class'] or 'none') for o, osd in state['osds'].items()}
        # No target: out, or CRUSH weight ~0 (calculate_pg_distribution() treats it as 0)
        draining = {o for o, osd in state['osds'].items() if not osd['in'] or osd['crush_weight'] < 0.0001}
        try:
            while True:
                plan, fingerprint = coral.plan_upmaps(state, logger)
                outcome = coral.run_upmap_plan(
                    sim, plan, fingerprint, interval, logger, sleep=sim.sleep,
                    failure_domains=coral.pool_failure_domains(state), pool_osds=coral.pool_rule_osds(state),
                    osds=state['osds'], max_backfills=max_backfills, fill_limit=fill_limit)
                if outcome != 'replan':
                    break
                state, _ = coral.load_state(sim, logger, pin=True, is_dryrun=False)
            planned = len(plan)
            # Let the last backfills land
            while sim.busy():
                sim.sleep(interval)
        except SimulationLimit:
            status = 'truncated'
            planned = len(plan)
        except SimulationStalled as e:
            status = f'stalled: {e}'
            planned = len(plan)
    return {
        'sim': sim,
        'status': status,
        'samples': sim.samples.all(),
        'osds': [{'id': o, 'class': meta.get(o, 'none'), 'size': sim.size[o], 'draining': o in draining}
                 for o in sim.osd_ids],
        'pgs': len(sim.pgs),
        'planned': planned,
        'changes': sim.changes,
        'moved': sim.moved,
        'seconds': sim.now,
        'nearfull': osd_dump.get('nearfull_ratio', 0.85),
        'backfillfull': osd_dump.get('backfillfull_ratio', 0.90),
        'settings': {'max_backfills': max_backfills, 'rate': rate, 'jitter': jitter, 'interval': interval,
                     'fill_limit': fill_limit},
        'runtime': time.monotonic() - started,
    }


def class_members(result, cls):
    """(indices into result['osds'] of the class's OSDs that have a target,
    indices of those draining). The class's range, spread and band are
    of the first; draining OSDs only head for empty. If every OSD of the
    class is draining, they're all in the first list."""
    members = [i for i, o in enumerate(result['osds']) if o['class'] == cls]
    kept = [i for i in members if not result['osds'][i]['draining']]
    if not kept:
        return members, []
    return kept, [i for i in members if result['osds'][i]['draining']]


def class_stats(result):
    """[(class, osd count, draining count, (start min, max, stdev), (end min, max, stdev))]
    in percent, over the OSDs that have a target."""
    samples = result['samples']
    first, last = samples[0].util, samples[-1].util
    rows = []
    for cls in sorted({o['class'] for o in result['osds']}):
        idx, draining = class_members(result, cls)

        def spread(util):
            values = [util[i] / 10 for i in idx]
            return min(values), max(values), statistics.pstdev(values)
        rows.append((cls, len(idx), len(draining), spread(first), spread(last)))
    return rows


def balanced_at(result, tolerance=0.5):
    """{class: seconds} when each class was balanced: the first sample after
    which its fullest and emptiest OSDs (those with a target) both stay
    within tolerance points of where they end."""
    samples = result['samples']
    times = {}
    for cls in sorted({o['class'] for o in result['osds']}):
        idx, _ = class_members(result, cls)
        lo_end = min(samples[-1].util[i] for i in idx)
        hi_end = max(samples[-1].util[i] for i in idx)
        at = 0.0
        for k in range(len(samples) - 1, -1, -1):
            util = samples[k].util
            if (abs(max(util[i] for i in idx) - hi_end) > tolerance * 10 or
                    abs(min(util[i] for i in idx) - lo_end) > tolerance * 10):
                at = samples[k + 1].t if k + 1 < len(samples) else samples[k].t
                break
        times[cls] = at
    return times


def draining_text(result):
    """'osd.2 41.0% -> 0.0%, ...' for the draining OSDs, or ''."""
    first, last = result['samples'][0].util, result['samples'][-1].util
    return ", ".join(f"osd.{o['id']} {first[i] / 10:.1f}% -> {last[i] / 10:.1f}%"
                     for i, o in enumerate(result['osds']) if o['draining'])


def format_duration(seconds):
    if seconds < 3600:
        return f"{seconds / 60:.0f} min"
    if seconds < 86400 * 2:
        return f"{seconds / 3600:.1f} h"
    return f"{seconds / 86400:.1f} days"


def describe_settings(s):
    fill = s.get('fill_limit')
    return (f"osd_max_backfills {s['max_backfills']}, {s['rate'] / MiB:g} MiB/s per backfill "
            f"(\u00b1{s['jitter'] * 100:g}%), rounds every {s['interval']:g}s, "
            f"--max-fill {f'{fill:.0%}' if fill is not None else 'nearfull_ratio'}")


def upmaps_text(result):
    """'1200 PGs (1500 mappings) -> 900 PGs (1100 mappings)': PGs with
    pg_upmap_items and the from -> to pairs in them, at the start and end."""
    first, last = result['samples'][0], result['samples'][-1]
    return (f"{first.upmaps} PGs ({first.mappings} mappings) at the start -> "
            f"{last.upmaps} PGs ({last.mappings} mappings) at the end")


def progress_text(sample):
    """One status line for a Sample while the simulation runs."""
    return (f"{format_duration(sample.t):>9} simulated  backfilling {sample.backfilling:5}  "
            f"waiting {sample.waiting:5}  upmaps {sample.upmaps:6}  mappings {sample.mappings:6}  "
            f"backfilled {sample.moved / TiB:8.2f} TiB")


class ProgressLine:
    """Shows progress_text() on a stream while the simulation runs, at most every
    `every` seconds (wall clock): rewritten in place if in_place, else as a
    new line each time."""

    def __init__(self, stream, in_place, every, clock=time.monotonic):
        self.stream, self.tty, self.every, self.clock = stream, in_place, every, clock
        self.last = None
        self.latest = None
        self.shown = None

    def __call__(self, sample):
        self.latest = sample
        now = self.clock()
        if self.last is None or now - self.last >= self.every:
            self.last = now
            self.show(sample)

    def show(self, sample):
        text = progress_text(sample)
        if self.tty:
            self.stream.write("\r" + text + "\033[K")
        else:
            self.stream.write(text + "\n")
        self.stream.flush()
        self.shown = sample

    def done(self):
        """Show the last sample, and end the line on a terminal."""
        if self.latest is not None and self.latest is not self.shown:
            self.show(self.latest)
        if self.tty and self.shown is not None:
            self.stream.write("\n")
            self.stream.flush()


def report(result):
    """Text summary of a simulation."""
    s = result['settings']
    lines = [
        f"{len(result['osds'])} OSDs, {result['pgs']} PGs; {result['planned']} PG(s) in the plan, "
        f"{result['changes']} upmap change(s) sent",
        f"Simulated {format_duration(result['seconds'])} ({result['status']}); "
        f"{result['moved'] / TiB:.2f} TiB written to backfill targets",
        f"Settings: {describe_settings(s)}",
        f"Upmaps: {upmaps_text(result)}",
    ]
    balanced = balanced_at(result)
    for cls, count, drained, start, end in class_stats(result):
        lines.append(f"  {cls}: {count} OSDs  start {start[0]:.1f}-{start[1]:.1f}% (sd {start[2]:.2f})  "
                     f"end {end[0]:.1f}-{end[1]:.1f}% (sd {end[2]:.2f})  "
                     f"balanced at {format_duration(balanced[cls])}"
                     + (f"  (+{drained} draining, not counted)" if drained else ""))
    if draining_text(result):
        lines.append(f"  Draining (no target): {draining_text(result)}")
    return "\n".join(lines)


def report_data(result):
    """The JSON the HTML page draws from."""
    samples = downsample(result['samples'])
    x = [round(s.t / 3600, 4) for s in samples]
    classes = []
    for cls in sorted({o['class'] for o in result['osds']}):
        idx, draining = class_members(result, cls)
        # every OSD's line, those with a target first; the band is of those
        series = [[s.util[i] for s in samples] for i in idx + draining]
        per_time = list(zip(*series[:len(idx)]))
        start = [line[0] for line in series[:len(idx)]]
        order = sorted(range(len(idx)), key=lambda k: (-start[k], k))
        n = min(EXTREME_LINES, len(idx) // 2) if len(idx) > 1 else len(idx)
        classes.append({
            'name': cls,
            'osds': [result['osds'][i]['id'] for i in idx + draining],
            'draining': list(range(len(idx), len(idx) + len(draining))),
            'u': series,
            'min': [min(v) for v in per_time],
            'med': [statistics.median(v) for v in per_time],
            'max': [max(v) for v in per_time],
            'fullest': order[:n],
            'emptiest': order[::-1][:n],
        })
    return {
        'x': x,
        'classes': classes,
        'nearfull': round(result['nearfull'] * 1000),
        'backfillfull': round(result['backfillfull'] * 1000),
        'backfilling': [s.backfilling for s in samples],
        'waiting': [s.waiting for s in samples],
        'moved': [round(s.moved / TiB, 4) for s in samples],
        'upmaps': [s.upmaps for s in samples],
        'mappings': [s.mappings for s in samples],
    }


def render_html(result, title):
    """A self-contained HTML report (uPlot loaded from a CDN)."""
    data = json.dumps(report_data(result), separators=(',', ':')).replace('</', '<\\/')
    s = result['settings']
    balanced = balanced_at(result)
    rows = "".join(
        f"<tr><td>{html.escape(cls)}</td><td>{count}{f' (+{drained} draining)' if drained else ''}</td>"
        f"<td>{a[0]:.1f}&ndash;{a[1]:.1f}%</td><td>{a[2]:.2f}</td>"
        f"<td>{b[0]:.1f}&ndash;{b[1]:.1f}%</td><td>{b[2]:.2f}</td>"
        f"<td>{html.escape(format_duration(balanced[cls]))}</td></tr>"
        for cls, count, drained, a, b in class_stats(result))
    if draining_text(result):
        rows += (f'<tr><td colspan="7" class="note">Draining OSDs (no target, not counted above): '
                 f'{html.escape(draining_text(result))}</td></tr>')
    facts = [
        (f"{len(result['osds'])}", "OSDs"),
        (f"{result['pgs']}", "PGs"),
        (f"{result['planned']}", "PGs to move"),
        (format_duration(result['seconds']), "simulated"),
        (f"{result['moved'] / TiB:.2f} TiB", "backfilled"),
        (f"{result['samples'][0].upmaps} \u2192 {result['samples'][-1].upmaps}", "PGs with upmaps"),
        (f"{result['samples'][0].mappings} \u2192 {result['samples'][-1].mappings}", "upmap mappings"),
    ]
    fact_html = "".join(f'<div class="fact"><b>{html.escape(v)}</b><span>{html.escape(k)}</span></div>'
                        for v, k in facts)
    status = '' if result['status'] == 'done' else \
        f'<p class="warn">Simulation {html.escape(result["status"])}.</p>'
    return HTML_TEMPLATE.format(
        title=html.escape(title), uplot_js=UPLOT_JS, uplot_css=UPLOT_CSS, data=data, facts=fact_html,
        rows=rows, status=status,
        settings=html.escape(describe_settings(s)))


HTML_TEMPLATE = """<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>{title} balance simulation</title>
<link rel="stylesheet" href="{uplot_css}">
<style>
:root {{
  --bg: #f7f7f5; --card: #ffffff; --ink: #1d1d1f; --ink-2: #5b5b60; --line: #e3e3e0;
  --band: rgba(90, 110, 140, 0.16); --edge: #8a94a6; --median: #1d1d1f;
  --full: #c2410c; --empty: #1d4ed8; --all: rgba(80, 80, 90, 0.35); --drain: #7c3aed;
  --nearfull: #b45309; --backfillfull: #b91c1c; --accent: #2563eb; --wait: #d97706; --moved: #15803d;
  --upmaps: #0f766e; --mappings: #be185d;
}}
@media (prefers-color-scheme: dark) {{
  :root:not([data-theme="light"]) {{
    --bg: #141416; --card: #1d1d20; --ink: #ececef; --ink-2: #a1a1a8; --line: #303036;
    --band: rgba(150, 170, 200, 0.18); --edge: #7d8799; --median: #ececef;
    --full: #fb923c; --empty: #60a5fa; --all: rgba(200, 200, 210, 0.3); --drain: #c084fc;
    --nearfull: #f59e0b; --backfillfull: #f87171; --accent: #60a5fa; --wait: #fbbf24; --moved: #4ade80;
    --upmaps: #2dd4bf; --mappings: #f472b6;
  }}
}}
:root[data-theme="dark"] {{
  --bg: #141416; --card: #1d1d20; --ink: #ececef; --ink-2: #a1a1a8; --line: #303036;
  --band: rgba(150, 170, 200, 0.18); --edge: #7d8799; --median: #ececef;
  --full: #fb923c; --empty: #60a5fa; --all: rgba(200, 200, 210, 0.3); --drain: #c084fc;
  --nearfull: #f59e0b; --backfillfull: #f87171; --accent: #60a5fa; --wait: #fbbf24; --moved: #4ade80;
  --upmaps: #2dd4bf; --mappings: #f472b6;
}}
* {{ box-sizing: border-box; }}
body {{ margin: 0; background: var(--bg); color: var(--ink);
  font: 15px/1.5 system-ui, -apple-system, "Segoe UI", sans-serif; }}
main {{ max-width: 1200px; margin: 0 auto; padding: 24px 16px 48px; }}
h1 {{ font-size: 22px; margin: 0 0 4px; }}
h2 {{ font-size: 17px; margin: 0; }}
.sub {{ color: var(--ink-2); margin: 0 0 16px; }}
.facts {{ display: flex; flex-wrap: wrap; gap: 12px; margin: 16px 0; }}
.fact {{ background: var(--card); border: 1px solid var(--line); border-radius: 8px; padding: 10px 14px; }}
.fact b {{ display: block; font-size: 18px; }}
.fact span {{ color: var(--ink-2); font-size: 13px; }}
.card {{ background: var(--card); border: 1px solid var(--line); border-radius: 10px; padding: 16px; margin: 16px 0; }}
.head {{ display: flex; flex-wrap: wrap; gap: 8px 16px; align-items: baseline; justify-content: space-between; }}
.readout {{ color: var(--ink-2); font-size: 13px; min-height: 20px; margin: 6px 0; font-variant-numeric: tabular-nums; }}
.key {{ display: flex; flex-wrap: wrap; gap: 4px 16px; color: var(--ink-2); font-size: 13px; }}
.key i {{ display: inline-block; width: 14px; height: 3px; vertical-align: middle; margin-right: 6px; }}
label {{ font-size: 14px; color: var(--ink-2); cursor: pointer; }}
.table-wrap {{ overflow-x: auto; }}
table {{ border-collapse: collapse; font-size: 14px; font-variant-numeric: tabular-nums; }}
th, td {{ text-align: right; padding: 4px 10px; border-bottom: 1px solid var(--line); }}
th:first-child, td:first-child {{ text-align: left; }}
th {{ color: var(--ink-2); font-weight: 600; }}
.warn {{ color: var(--backfillfull); font-weight: 600; }}
.note {{ color: var(--ink-2); font-size: 13px; }}
.chart {{ width: 100%; }}
.u-legend {{ color: var(--ink); }}
</style>
</head>
<body>
<main>
<h1>{title}</h1>
<p class="sub">How full each OSD gets while coral balances, in simulated time. {settings}.</p>
{status}
<div class="facts">{facts}</div>
<div class="card table-wrap">
<table>
<thead><tr><th>Class</th><th>OSDs</th><th>Start range</th><th>Start sd</th><th>End range</th><th>End sd</th><th>Balanced at</th></tr></thead>
<tbody>{rows}</tbody>
</table>
</div>
<div id="classes"></div>
<div class="card">
<div class="head"><h2>Backfill activity</h2></div>
<div class="chart" id="activity"></div>
</div>
<div class="card">
<div class="head"><h2>Upmaps</h2></div>
<p class="note">PGs with pg_upmap_items, and the from&rarr;to mappings in them.</p>
<div class="chart" id="upmaps"></div>
</div>
<p class="note">Simulated with coral's own planning and stepping against a model of the captured cluster:
backfill reservations as Ceph grants them, each backfill at a fixed rate, targets filling as it runs.
Client I/O, data growth, degraded-PG recovery and peering delays aren't modelled.</p>
</main>
<script id="data" type="application/json">{data}</script>
<script src="{uplot_js}"></script>
<script>
(function () {{
  const D = JSON.parse(document.getElementById('data').textContent);
  const css = (name) => getComputedStyle(document.documentElement).getPropertyValue(name).trim();
  const pct = (v) => v == null ? null : v / 10;
  const plots = [];

  function axes(yLabel) {{
    const ink = css('--ink-2'), grid = css('--line');
    return [
      {{ label: 'simulated hours', stroke: ink, grid: {{ stroke: grid }}, ticks: {{ stroke: grid }} }},
      {{ label: yLabel, stroke: ink, grid: {{ stroke: grid }}, ticks: {{ stroke: grid }} }},
    ];
  }}

  function width(el) {{ return Math.max(280, el.clientWidth); }}

  function classPlot(cls, el, readout, showAll) {{
    const n = D.x.length;
    const flat = (v) => new Array(n).fill(v / 10);
    const data = [D.x, cls.max.map(pct), cls.min.map(pct), cls.med.map(pct), flat(D.nearfull), flat(D.backfillfull)];
    const series = [
      {{}},
      {{ label: 'max', stroke: css('--edge'), width: 1 }},
      {{ label: 'min', stroke: css('--edge'), width: 1 }},
      {{ label: 'median', stroke: css('--median'), width: 2 }},
      {{ label: 'nearfull', stroke: css('--nearfull'), width: 1.5, dash: [6, 4] }},
      {{ label: 'backfillfull', stroke: css('--backfillfull'), width: 1.5, dash: [6, 4] }},
    ];
    const add = (k, color) => {{
      data.push(cls.u[k].map(pct));
      series.push({{ label: 'osd.' + cls.osds[k], stroke: color, width: 1 }});
    }};
    const draining = new Set(cls.draining);
    if (showAll) {{
      cls.u.forEach((_, k) => {{ if (!draining.has(k)) add(k, css('--all')); }});
    }} else {{
      cls.fullest.forEach((k) => add(k, css('--full')));
      cls.emptiest.forEach((k) => add(k, css('--empty')));
    }}
    cls.draining.forEach((k) => add(k, css('--drain')));
    let focused = null;
    const show = (u) => {{
      const i = u.cursor.idx;
      if (i == null) {{ readout.textContent = 'Hover a line to see its OSD.'; return; }}
      const at = 'at ' + D.x[i].toFixed(1) + ' h';
      const band = 'min ' + data[2][i].toFixed(1) + '%, median ' + data[3][i].toFixed(1) + '%, max ' + data[1][i].toFixed(1) + '%';
      if (focused != null && focused >= 6) {{
        readout.textContent = series[focused].label + ': ' + data[focused][i].toFixed(1) + '% ' + at + '  (' + band + ')';
      }} else {{
        readout.textContent = band + ' ' + at;
      }}
    }};
    // Fit the data; show nearfull/backfillfull when they're within 10 points of it
    const drainLow = cls.draining.length ? Math.min(...cls.draining.map((k) => Math.min(...cls.u[k]))) : Infinity;
    const lo = Math.min(Math.min(...cls.min), drainLow) / 10, hi = Math.max(...cls.max) / 10;
    let top = hi + 2;
    [D.nearfull, D.backfillfull].forEach((t) => {{ if (t / 10 <= hi + 10) top = Math.max(top, t / 10 + 1); }});
    const opts = {{
      width: width(el), height: 360,
      scales: {{ x: {{ time: false }}, y: {{ range: [Math.max(0, Math.floor(lo - 2)), Math.ceil(top)] }} }},
      series, axes: axes('utilization %'),
      bands: [{{ series: [1, 2], fill: css('--band') }}],
      legend: {{ show: false }},
      cursor: {{ focus: {{ prox: 24 }} }},
      focus: {{ alpha: 0.3 }},
      hooks: {{
        setSeries: [(u, i) => {{ focused = i; show(u); }}],
        setCursor: [(u) => show(u)],
      }},
    }};
    return new uPlot(opts, data, el);
  }}

  function activityPlot(el) {{
    const ink = css('--ink-2'), grid = css('--line');
    const opts = {{
      width: width(el), height: 260,
      scales: {{ x: {{ time: false }} }},
      series: [
        {{ label: 'hours' }},
        {{ label: 'PGs backfilling', stroke: css('--accent'), width: 2, scale: 'pgs' }},
        {{ label: 'PGs waiting', stroke: css('--wait'), width: 2, scale: 'pgs' }},
        {{ label: 'TiB backfilled', stroke: css('--moved'), width: 2, scale: 'tib' }},
      ],
      axes: [
        {{ label: 'simulated hours', stroke: ink, grid: {{ stroke: grid }}, ticks: {{ stroke: grid }} }},
        {{ label: 'PGs', scale: 'pgs', stroke: ink, grid: {{ stroke: grid }}, ticks: {{ stroke: grid }} }},
        {{ label: 'TiB', scale: 'tib', side: 1, stroke: ink, grid: {{ show: false }}, ticks: {{ stroke: grid }} }},
      ],
    }};
    return new uPlot(opts, [D.x, D.backfilling, D.waiting, D.moved], el);
  }}

  function upmapPlot(el) {{
    const ink = css('--ink-2'), grid = css('--line');
    const opts = {{
      width: width(el), height: 260,
      scales: {{ x: {{ time: false }} }},
      series: [
        {{ label: 'hours' }},
        {{ label: 'PGs with upmaps', stroke: css('--upmaps'), width: 2 }},
        {{ label: 'upmap mappings', stroke: css('--mappings'), width: 2 }},
      ],
      axes: axes('count'),
    }};
    return new uPlot(opts, [D.x, D.upmaps, D.mappings], el);
  }}

  function build() {{
    plots.splice(0).forEach((p) => p.destroy());
    const root = document.getElementById('classes');
    D.classes.forEach((cls, c) => {{
      let card = document.getElementById('class-' + c);
      if (!card) {{
        card = document.createElement('div');
        card.className = 'card';
        card.id = 'class-' + c;
        card.innerHTML =
          '<div class="head"><h2></h2><label><input type="checkbox"> Show every OSD (' + cls.osds.length + ')</label></div>' +
          '<div class="key"><span><i style="background:var(--median)"></i>median</span>' +
          '<span><i style="background:var(--band);height:10px"></i>min to max</span>' +
          '<span><i style="background:var(--full)"></i>fullest at start</span>' +
          '<span><i style="background:var(--empty)"></i>emptiest at start</span>' +
          (cls.draining.length ? '<span><i style="background:var(--drain)"></i>draining (no target)</span>' : '') +
          '<span><i style="background:var(--nearfull)"></i>nearfull</span>' +
          '<span><i style="background:var(--backfillfull)"></i>backfillfull</span></div>' +
          '<div class="readout"></div><div class="chart"></div>';
        card.querySelector('h2').textContent = 'Device class ' + cls.name;
        card.querySelector('input').addEventListener('change', build);
        root.appendChild(card);
      }}
      const el = card.querySelector('.chart');
      el.innerHTML = '';
      const showAll = card.querySelector('input').checked;
      plots.push(classPlot(cls, el, card.querySelector('.readout'), showAll));
    }});
    const act = document.getElementById('activity');
    act.innerHTML = '';
    plots.push(activityPlot(act));
    const ups = document.getElementById('upmaps');
    ups.innerHTML = '';
    plots.push(upmapPlot(ups));
  }}

  build();
  let pending = null;
  window.addEventListener('resize', () => {{
    clearTimeout(pending);
    pending = setTimeout(() => plots.forEach((p) => p.setSize({{ width: width(p.root.parentNode), height: p.height }})), 150);
  }});
  window.matchMedia('(prefers-color-scheme: dark)').addEventListener('change', build);
}})();
</script>
</body>
</html>
"""


def main():
    parser = argparse.ArgumentParser(description="Simulate coral balancing a captured cluster and graph OSD fullness")
    parser.add_argument('capture', help="capture .tar.gz or directory (osd_dump.json, pg_dump.json, "
                                        "osd_crush_rule_dump.json, osd_crush_tree_shadow.json)")
    parser.add_argument('-o', '--output', help="HTML report to write (default: <capture name>.html)")
    parser.add_argument('--max-backfills', type=int, default=1,
                        help="osd_max_backfills on every OSD (default 1, what mclock allows)")
    parser.add_argument('--rate', type=float, default=50, help="MiB/s each backfill copies at (default 50)")
    parser.add_argument('--jitter', type=float, default=0.25,
                        help="vary each backfill's rate by up to this fraction (default 0.25)")
    parser.add_argument('--max-fill', type=coral.fill_ratio, metavar='RATIO',
                        help="coral's --max-fill (default: the cluster's nearfull_ratio)")
    parser.add_argument('--interval', type=float, default=60, help="seconds between coral's rounds (default 60)")
    parser.add_argument('--max-days', type=float, default=30, help="stop after this much simulated time (default 30)")
    parser.add_argument('--title', help="report title (default: the capture's name)")
    parser.add_argument('-v', '--verbose', action='store_true', help="show coral's log")
    args = parser.parse_args()

    name = os.path.basename(args.capture.rstrip('/'))
    for suffix in ('.tar.gz', '.tgz'):
        if name.endswith(suffix):
            name = name[:-len(suffix)]
    logger = logging.getLogger('coral.simulate')
    logger.propagate = False
    if args.verbose:
        handler = logging.StreamHandler(sys.stderr)
        handler.setFormatter(logging.Formatter('%(levelname)s %(message)s'))
        logger.addHandler(handler)
        logger.setLevel(logging.INFO)
    else:
        logger.addHandler(logging.NullHandler())

    # On a terminal the status line is rewritten in place; with -v (coral's log on
    # stderr too) or into a file, it's a line every round or every 10 s
    in_place = sys.stderr.isatty() and not args.verbose
    progress = ProgressLine(sys.stderr, in_place, 0.2 if in_place else 0 if args.verbose else 10.0)
    try:
        result = simulate(load_capture(args.capture), max_backfills=args.max_backfills, rate=args.rate * MiB,
                          interval=args.interval, max_days=args.max_days, jitter=args.jitter,
                          fill_limit=args.max_fill, logger=logger, progress=progress)
    finally:
        progress.done()
    print(report(result))
    output = args.output or f"{name}.html"
    with open(output, 'w') as f:
        f.write(render_html(result, args.title or name))
    print(f"Wrote {output} (simulation took {result['runtime']:.1f}s)")


if __name__ == '__main__':
    main()
