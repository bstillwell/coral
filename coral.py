#!/usr/bin/env python3

import argparse
import concurrent.futures
import copy
import itertools
import json
import logging
import heapq
import math
import rados
import re
import shutil
import sys
import time
from collections import Counter, defaultdict

BLUE = '\033[0;34m'
CYAN = '\033[0;36m'
GREEN = '\033[0;32m'
RED = '\033[0;31m'
L_RED = '\033[1;31m'
YELLOW = '\033[0;33m'
RESET = '\033[0m'

CRUSH_ITEM_NONE = 0x7fffffff

# Box-drawing characters in the tables, and their plain-ASCII stand-ins
ASCII_BORDERS = str.maketrans('┌┬┐├┼┤└┴┘─│', '+++++++++-|')

def print_table_line(line=''):
    """Print a line of a table. Unless stdout is a terminal, the borders are
    plain ASCII: some programs that capture output, like procps watch built
    without UTF-8 support, drop every non-ASCII byte, which erases the border
    lines and the column separators."""
    print(line if sys.stdout.isatty() else line.translate(ASCII_BORDERS))

def main():
    parser = argparse.ArgumentParser(description="Coral (Clyso Optimized RebALancer)")
    parser.add_argument('--preview', action='store_true',
                        help="Show the current and future cluster state based on existing PG up/acting sets only — no rebalancing computation, no cluster or log writes")
    parser.add_argument('--apply', action='store_true',
                        help="Apply the upmap changes to the cluster, one shard per PG at a time: every --interval seconds, each PG that is active+clean and not yet at its target gets its next single-shard change. Runs until every PG is at its target. Without this flag, coral runs in dry-run mode and prints the first round of pg-upmap-items commands instead.")
    parser.add_argument('--interval', type=float, default=60,
                        help="Seconds between rounds when applying (default: 60)")
    parser.add_argument('--max-backfills', type=int, metavar='N',
                        help="Backfills each OSD takes part in at once, as a PG's primary and again as a target. "
                             "coral only starts a change whose backfill can start right away. Default: each OSD's "
                             "osd_max_backfills from the cluster's configuration database (1 under the mclock "
                             "scheduler unless osd_mclock_override_recovery_settings is true)")
    parser.add_argument('--max-fill', type=fill_ratio, metavar='RATIO',
                        help="Don't start a backfill that would take an OSD past RATIO full (e.g. 0.90 or 90%%) "
                             "before data moves off it, counting the backfills already on their way to it, "
                             "unless the OSD ends up fuller than that once balanced. Moves off OSDs that are "
                             "held back go first. Default: the cluster's nearfull_ratio")
    parser.add_argument('--merge', action='append', metavar='POOL:PG_NUM',
                        help="Merge POOL down to PG_NUM PGs. coral first moves each PG that's about to merge onto "
                             "the OSDs of the PG it merges into and removes that PG's upmap items, then lowers "
                             "pg_num itself, a stage at a time, so every merge can happen at once. Balancing "
                             "starts once the merge is done. Can be given more than once.")
    parser.add_argument('--split', action='append', metavar='POOL:PG_NUM',
                        help="Split POOL up to PG_NUM PGs: coral raises pg_num and speeds the split up (pinning "
                             "every remapped PG where its data is, so the mgr never waits on backfill), then "
                             "balances the smaller PGs. Can be given more than once.")
    parser.add_argument('--failure-domain', action='append', metavar='POOL:TYPE',
                        help="Change POOL's failure domain to TYPE (e.g. rack): coral creates a rule like the "
                             "pool's current one with that failure domain, moves only the shards that would break "
                             "it (one at a time, staying valid under the current rule), then switches the pool to "
                             "the new rule inside a brief norebalance window and pins every PG where its data is, "
                             "so nothing is misplaced. Can be given more than once.")
    parser.add_argument('--crush-rule', action='append', metavar='POOL:RULE',
                        help="Like --failure-domain, but switch POOL to an existing CRUSH rule RULE (a simple "
                             "take/choose/emit rule over the same OSDs as the pool's current rule).")
    parser.add_argument('--watch', nargs='?', type=float, const=WATCH_INTERVAL, metavar='SECONDS',
                        help=f"Like --preview, redrawn every SECONDS (default {WATCH_INTERVAL}) until Ctrl-C. When "
                             f"the table doesn't fit the screen it shows a summary and the OSDs that are fullest "
                             f"or changing most. Each refresh reads only small queries; PG sizes are reloaded "
                             f"every {WATCH_FULL_REFRESH // 60} minutes or when the cluster's layout changes.")
    parser.add_argument('--preview-pgs', action='store_true',
                        help="After the usage table, print a per-OSD breakdown of future PGs by pool with their target floor/ceil")
    args = parser.parse_args()

    is_preview = args.preview or args.watch is not None
    is_dryrun = is_preview or not args.apply

    logger = setup_logging("/var/log/ceph/coral.log", is_preview=is_preview)
    logger.info("Initializing Coral Balancer")

    # Connect to the cluster
    logger.debug("Connecting to Ceph cluster")
    cluster = rados.Rados(conffile="/etc/ceph/ceph.conf")
    cluster.connect()
    try:
        if args.watch is not None:
            run_watch(cluster, args, logger)
        else:
            run_coral(cluster, args, is_preview, is_dryrun, logger)
    except (CephCommandError, PreflightError) as e:
        logger.error(str(e))
        if is_preview:
            print(f"{RED}ERROR: {e}{RESET}", file=sys.stderr)
        sys.exit(1)
    finally:
        # Disconnect from the cluster
        logger.debug("Disconnecting from Ceph cluster")
        cluster.shutdown()

def run_coral(cluster, args, is_preview, is_dryrun, logger):
    # Check for anything that would fight or block coral's changes
    osd_dump = get_osd_dump(cluster)
    errors, warnings = preflight_checks(cluster, osd_dump)
    print_preflight(errors, warnings, logger)
    if errors and not is_dryrun:
        raise PreflightError("Not applying any changes until the errors above are fixed")

    # Pools that are splitting or merging PGs: speed the change up before
    # balancing. --merge POOL:PG_NUM starts a merge.
    splitting = splitting_pools(osd_dump)
    goals = parse_merge_goals(getattr(args, 'merge', None), osd_dump)
    merging = merge_goals_left(osd_dump, goals)

    # Get the current state of the cluster, built on the osd dump read above
    cluster_state = get_cluster_state(cluster, logger, osd_dump)

    # Pools whose PGs are too large to balance well: suggest splitting them
    try:
        max_pgs = mon_max_pg_per_osd(mon_json(cluster, 'config dump'))
    except CephCommandError:
        max_pgs = DEFAULT_MON_MAX_PG_PER_OSD
    split_goals = parse_split_goals(getattr(args, 'split', None), osd_dump, cluster_state, max_pgs, goals)
    domain_goals = parse_domain_goals(getattr(args, 'failure_domain', None), getattr(args, 'crush_rule', None),
                                      osd_dump, cluster_state,
                                      busy_pools=set(splitting) | set(merging) | set(split_goals) | set(goals))
    announce_pg_splits(pg_split_suggestions(cluster_state, osd_dump, max_pgs), max_pgs)

    # --split POOL:PG_NUM: raise pg_num, then speed the split up like any other
    if split_goals:
        started = start_splits(cluster, osd_dump, split_goals, is_dryrun, logger)
        if is_dryrun:
            splitting = {**splitting, **started}
        else:
            osd_dump = get_osd_dump(cluster)
            splitting = splitting_pools(osd_dump)

    # Degraded PGs: put their recovery first, holding everything else in place
    degraded = degraded_pgs(cluster_state['pgs'])
    if degraded:
        announce_recovery(len(degraded), is_dryrun, osd_dump)
    if splitting:
        announce_splits(splitting, is_dryrun)
    if merging:
        announce_merges(osd_dump, goals, is_dryrun)
    announce_domain_changes(domain_goals, is_dryrun)

    pins = recovery = {}
    if (degraded or splitting or merging or domain_goals) and not is_dryrun:
        try:
            cluster_state = wait_out_holds(cluster, cluster_state, args.interval, logger,
                                           getattr(args, "max_backfills", None), goals, domain_goals)
        except KeyboardInterrupt:
            logger.info("Interrupted while holding data in place. Re-run to continue.")
            return
        degraded, splitting, merging, domain_goals = set(), {}, {}, {}
    else:
        if degraded and not is_preview:
            # The dry run shows the recovery pins, and the table where they put the data
            recovery, report = recovery_pins(cluster_state)
            announce_blockers(report, cluster_state)
            apply_pins(cluster_state, recovery)
        elif not is_preview and not splitting and not merging and not domain_goals:
            # PGs waiting in backfill_wait are pinned where their data is first
            # (a dry run only plans as if they were). During a split or merge,
            # the hold pins them along with every other remapped PG.
            pins = pin_waiting_pgs(cluster, cluster_state, is_dryrun, logger)
            if pins:
                announce_waiting_pins(pins, is_dryrun)
        # Future OSD usage based on the 'up' set
        calculate_usage(cluster_state, logger)

    # In preview mode, skip the rebalancing computation entirely so the
    # displayed current/future state reflects only what the cluster will do on
    # its own from existing PG up/acting sets. While PGs are degraded or a pool
    # is splitting or merging, the dry run shows the pins and merge steps
    # instead of a balance plan.
    if not is_preview and not splitting and not degraded and not merging and not domain_goals:
        # Work out the target placement for every PG
        plan, fingerprint = plan_upmaps(cluster_state, logger)

    # Provide a nice display of current and future OSD usage
    display_usage(cluster_state)

    if args.preview_pgs:
        display_pgs_by_pool(cluster_state)

    if not is_preview:
        if is_dryrun:
            if pins:
                print(f"# Pin {len(pins)} PG(s) waiting in backfill_wait to the OSDs that hold their data now:")
                for pgid, items in pins.items():
                    send_upmap_items(None, pgid, items, True, logger)
            if degraded:
                print_recovery_pins(recovery, report, logger)
            elif splitting or merging or domain_goals:
                print_split_starts(osd_dump, split_goals, logger)
                limits = get_backfill_limits(cluster, osd_dump, cluster_state['osds'],
                                             getattr(args, 'max_backfills', None))
                if splitting:
                    print_split_holds(cluster_state, splitting, logger,
                                      exclude_pools=set(merging) | set(domain_goals))
                if merging:
                    print_merge_holds(cluster_state, osd_dump, goals, logger, limits)
                if domain_goals:
                    print_domain_holds(cluster_state, osd_dump, domain_goals, logger, limits)
            else:
                limits = get_backfill_limits(cluster, osd_dump, cluster_state['osds'],
                                             getattr(args, 'max_backfills', None))
                print_upmap_plan(cluster_state, plan, args.interval, logger, limits,
                                 getattr(args, 'max_fill', None))
        else:
            try:
                # Step every PG toward its target one shard at a time,
                # re-planning if the cluster changes underneath us
                while run_upmap_plan(cluster, plan, fingerprint, args.interval, logger,
                                     failure_domains=pool_failure_domains(cluster_state),
                                     pool_osds=pool_rule_osds(cluster_state),
                                     osds=cluster_state['osds'],
                                     max_backfills=getattr(args, 'max_backfills', None),
                                     fill_limit=getattr(args, 'max_fill', None)) == 'replan':
                    osd_dump = get_osd_dump(cluster)
                    splitting = splitting_pools(osd_dump)
                    merging = merge_goals_left(osd_dump, goals)
                    domain_goals = domain_goals_left(osd_dump, domain_goals)
                    degraded = degraded_pgs(parse_pg_info(get_pg_dump(cluster), osd_dump))
                    if degraded or splitting or merging or domain_goals:
                        if degraded:
                            announce_recovery(len(degraded), False, osd_dump)
                        if splitting:
                            announce_splits(splitting, False)
                        if merging:
                            announce_merges(osd_dump, goals, False)
                        announce_domain_changes(domain_goals, False)
                        cluster_state = wait_out_holds(cluster, cluster_state, args.interval, logger,
                                                       getattr(args, "max_backfills", None), goals, domain_goals)
                    else:
                        cluster_state, pins = load_state(cluster, logger, pin=True, is_dryrun=False)
                        if pins:
                            announce_waiting_pins(pins, False)
                    plan, fingerprint = plan_upmaps(cluster_state, logger)
            except KeyboardInterrupt:
                logger.info("Interrupted; stopping between rounds. Re-run to continue.")

def fill_ratio(text):
    """--max-fill: a ratio (0.9) or a percentage (90, 90%)."""
    try:
        value = float(text.rstrip('%'))
    except ValueError:
        raise argparse.ArgumentTypeError(f"not a number: {text!r}") from None
    if text.endswith('%') or value > 1:
        value /= 100
    if not 0 < value <= 1:
        raise argparse.ArgumentTypeError(f"{text!r} isn't between 0 and 100%")
    return value

def wait_out_holds(cluster, cluster_state, interval, logger, max_backfills=None, merge_goals=None,
                   domain_goals=None):
    """Hold data in place while PGs are degraded or pools are splitting
    (hold_in_place()), then return a fresh cluster state to plan the balance from."""
    hold_in_place(cluster, interval, logger, failure_domains=pool_failure_domains(cluster_state),
                  max_backfills=max_backfills, merge_goals=merge_goals, osds=cluster_state['osds'],
                  pool_osds=pool_rule_osds(cluster_state), domain_goals=domain_goals)
    cluster_state, pins = load_state(cluster, logger, pin=True, is_dryrun=False)
    if pins:
        announce_waiting_pins(pins, False)
    return cluster_state

def load_state(cluster, logger, pin=False, is_dryrun=True):
    """(cluster_state with usage calculated, {pgid: pin items}).

    With pin, PGs waiting in backfill_wait are first pinned to the OSDs that
    hold their data now (pin_waiting_pgs(); sent unless is_dryrun), and the
    state is what the cluster looks like with the pins.
    """
    cluster_state = get_cluster_state(cluster, logger)
    pins = pin_waiting_pgs(cluster, cluster_state, is_dryrun, logger) if pin else {}
    calculate_usage(cluster_state, logger)
    return cluster_state, pins

def pin_waiting_pgs(cluster, cluster_state, is_dryrun, logger):
    """Pin every PG waiting in backfill_wait to its acting set, like
    upmap-remapped. Returns {pgid: items} and updates cluster_state to match.

    A waiting PG holds misplaced data and a placement that can only change by
    restarting its backfill. Pinned, it's active+clean where it is, and the
    plan moves it one shard at a time once a backfill slot is free (see
    apply_upmap_round()), or leaves it if it's better off there. PGs that
    can't be pinned (degraded, an acting OSD out, ...: see pin_items()) stay
    as they are. With is_dryrun nothing is sent. (During a split,
    hold_in_place() pins every remapped PG instead.)
    """
    osds = cluster_state['osds']
    def is_in(osd_id):
        return osds.get(osd_id, {}).get('in', 0) != 0
    domains = pool_failure_domains(cluster_state)
    pins = {}
    for pgid, pg in cluster_state['pgs'].items():
        pool_id = int(pgid.split('.')[0])
        if 'backfill_wait' not in pg['state'] or pool_id not in cluster_state['pools']:
            continue
        bucket_map = domains.get(pool_id)
        items = pin_items(pg, cluster_state['pools'][pool_id]['type'] == 'replica', is_in,
                          bucket_map.get if bucket_map is not None else None)
        if items is None:
            continue
        pins[pgid] = items
    if not is_dryrun:
        accepted = send_upmap_batch(cluster, pins, False, logger)
        pins = {pgid: items for pgid, items in pins.items() if pgid in accepted}
    apply_pins(cluster_state, pins)
    return pins

def apply_pins(cluster_state, pins):
    """Update cluster_state's PGs as if {pgid: items} had been set."""
    osds = cluster_state['osds']
    def is_in(osd_id):
        return osds.get(osd_id, {}).get('in', 0) != 0
    for pgid, items in pins.items():
        pg = cluster_state['pgs'][pgid]
        raw = unapply_upmap_items(pg['up'], pg['upmaps'], is_in)
        pg['up'] = apply_upmap_items(raw, items, is_in)
        pg['upmaps'] = list(items)

def describe_rebuilds(targets):
    """'120 shard(s) rebuilding on 80 OSD(s), at most 2 per OSD'"""
    if not targets:
        return "nothing is rebuilding yet"
    return (f"{sum(targets.values())} shard(s) rebuilding on {len(targets)} OSD(s), "
            f"at most {max(targets.values())} per OSD")

def describe_waiting_shards(count):
    if not count:
        return ""
    return (f" {count} missing shard(s) have no OSD to rebuild on yet, though there's room for them: their OSD "
            f"is down but not out, and they stay as they are until it comes back or Ceph marks it out.")

def announce_recovery(count, is_dryrun, osd_dump):
    """Tell the user (on stdout, even with --preview) that recovery comes first."""
    backfillfull = min(osd_dump.get('backfillfull_ratio', 0.90), osd_dump.get('full_ratio', 0.95))
    nearfull = osd_dump.get('nearfull_ratio', 0.85)
    lead = "With --apply, coral" if is_dryrun else "Coral"
    print(f"{YELLOW}NOTE: {count} PG(s) are degraded or undersized: some of their data has fewer copies than it "
          f"should. {lead} puts their recovery ahead of balancing until every PG is whole again:{RESET}")
    print(f"{YELLOW}  - every other PG that's waiting to move is pinned to the OSDs that hold its data now (like "
          f"upmap-remapped), so no rebalancing competes with recovery for backfill slots;{RESET}")
    print(f"{YELLOW}  - each degraded PG keeps its surviving shards where they are, and its missing shards are "
          f"rebuilt on OSDs chosen to spread the rebuilds over as many disks as possible, so they run in "
          f"parallel. No OSD is filled past {backfillfull:.0%} (backfillfull), and OSDs past "
          f"{nearfull:.0%} (nearfull) are used only when nothing else fits.{RESET}")
    if 'noout' in osd_flags(osd_dump):
        print(f"{YELLOW}The noout flag is set, so Ceph doesn't mark down OSDs out or rebuild their shards "
              f"elsewhere. Coral leaves those shards alone too.{RESET}")
    print(f"{YELLOW}Balancing starts once no PG is degraded.{RESET}")

def degraded_pgs(pgs):
    """PGs with fewer copies of some data than they should have: state
    degraded (objects missing somewhere) or undersized (fewer OSDs than the
    pool's size)."""
    return {pgid for pgid, pg in pgs.items() if {'degraded', 'undersized'} & set(pg['state'])}

class TargetPicker:
    """Picks OSDs for shards that have to move, spreading them over as many
    OSDs as possible: fewest backfills already headed there first, then
    OSDs that stay below nearfull_ratio, then the preferred OSD, then the
    emptiest. Never past backfillfull_ratio (or full_ratio, if lower).

    Candidates are grouped (by failure domain, so a PG only looks at groups
    it doesn't use yet), each group a heap of (past nearfull, load,
    utilization) that's re-keyed lazily as OSDs take shards.
    """

    def __init__(self, cluster_state):
        self.osds = cluster_state['osds']
        self.hard = min(cluster_state.get('backfillfull_ratio', 0.90), cluster_state.get('full_ratio', 0.95))
        self.soft = cluster_state.get('nearfull_ratio', 0.85)
        self.incoming = Counter()   # bytes on their way to each OSD
        self.load = Counter()       # backfills headed to each OSD
        self._groups = {}

    def is_in(self, osd_id):
        return self.osds.get(osd_id, {}).get('in', 0) != 0

    def usable(self, osd_id):
        osd = self.osds.get(osd_id, {})
        return bool(osd.get('up')) and self.is_in(osd_id) and osd.get('size', 0) > 0

    def used(self, osd_id):
        osd = self.osds[osd_id]
        return osd.get('used', osd.get('current_usage', 0)) + self.incoming[osd_id]

    def add(self, osd_id, size):
        """osd_id takes a shard of size bytes."""
        self.load[osd_id] += 1
        self.incoming[osd_id] += size

    def fits(self, osd_id, size):
        return self.used(osd_id) + size <= self.osds[osd_id]['size'] * self.hard

    def _key(self, osd_id):
        fraction = self.used(osd_id) / self.osds[osd_id]['size']
        return (fraction > self.soft, self.load[osd_id], fraction, osd_id)

    def groups(self, cache_key, osd_ids, group_of):
        """{group: heap} of the usable osd_ids, built once per cache_key."""
        if cache_key not in self._groups:
            groups = defaultdict(list)
            for osd_id in osd_ids:
                if self.usable(osd_id):
                    groups[group_of(osd_id)].append((self._key(osd_id), osd_id))
            for heap in groups.values():
                heapq.heapify(heap)
            self._groups[cache_key] = groups
        return self._groups[cache_key]

    def _best_in(self, heap, fits):
        """The best OSD in heap for which fits() is true, or None; leaves the heap intact."""
        aside, found = [], None
        while heap:
            entry = heapq.heappop(heap)
            if entry[0] != self._key(entry[1]):
                heapq.heappush(heap, (self._key(entry[1]), entry[1]))
                continue
            aside.append(entry)
            if fits(entry[1]):
                found = entry[1]
                break
        for entry in aside:
            heapq.heappush(heap, entry)
        return found

    def pick(self, groups, size, others, bucket_of, preferred=None, extra_ok=None, allowed=()):
        """The OSD for a shard of size bytes whose PG keeps others, or None.

        groups is from groups(); bucket_of gives each OSD's failure domain,
        none of which may repeat one of others'. extra_ok(osd) can rule out
        more. preferred (e.g. the OSD Ceph picked) wins ties if it's in allowed.
        """
        taken = {bucket_of(o) for o in others}

        def fits(osd_id):
            return (osd_id not in others and bucket_of(osd_id) not in taken and self.fits(osd_id, size)
                    and (extra_ok is None or extra_ok(osd_id)))

        def rank(osd_id):
            fraction = (self.used(osd_id) + size) / self.osds[osd_id]['size']
            return (fraction > self.soft, self.load[osd_id], osd_id != preferred, fraction, osd_id)

        candidates = [self._best_in(heap, fits) for group, heap in groups.items()
                      if group is None or group not in taken]
        if preferred in allowed and self.usable(preferred) and fits(preferred):
            candidates.append(preferred)
        candidates = [o for o in candidates if o is not None]
        return min(candidates, key=rank) if candidates else None

    def eligible(self, groups, others, bucket_of, extra_ok=None):
        """Usable OSDs in groups in a failure domain none of others uses, full or not."""
        taken = {bucket_of(o) for o in others}
        return {o for group, heap in groups.items() if group is None or group not in taken
                for _, o in heap if o not in others and bucket_of(o) not in taken
                and (extra_ok is None or extra_ok(o))}

def recovery_pins(cluster_state, chosen=None, relief_from=()):
    """pg_upmap_items that put recovery first while PGs are degraded.
    Returns ({pgid: items}, report). The report has:
      targets:   Counter {osd: rebuilds headed there}
      no_domain: {pool_id: {pgs, shards, needed, type, domains}}: missing
                 shards with no usable OSD in a failure domain the PG doesn't
                 use; only expansion (or the failed OSDs coming back) helps
      no_room:   {pool_id: {pgs, shards, bytes, osds}}: missing shards whose
                 eligible OSDs (osds) would all pass the hard limit
      waiting:   missing shards Ceph has no OSD for yet although one is
                 eligible (their OSD is down but not out)
      blocking:  the OSDs of every no_room entry
      headroom:  {pool_id: bytes the pool's other usable OSDs take below nearfull}
      relief:    pool ids whose no_room shards fit in that headroom, i.e.
                 moving data off the blocking OSDs makes room

    Every remapped PG that isn't degraded is pinned to its acting set (see
    pin_items()), so no rebalancing competes with recovery for backfill
    reservations. Each degraded PG keeps the shards it still has where they
    are, and each shard it's missing gets a rebuild target picked to spread
    the rebuilds over as many OSDs as possible: fewest rebuilds already
    headed there first, then OSDs that stay below nearfull_ratio, then the
    target Ceph picked, then the emptiest. No target is taken past
    backfillfull_ratio (or full_ratio, if lower): Ceph wouldn't start a
    backfill there. A rebuild that has started, or whose target an earlier
    round or an upmap item already chose, keeps its target while it's still
    valid. chosen is {(pgid, slot): osd}, the targets picked in earlier rounds;
    it's updated in place.

    A shard whose OSD is down but not yet out has no target in Ceph's up set;
    it's left alone until Ceph marks the OSD out (or never, with noout).

    Missing shards that can't be placed are classified for the report: no
    usable OSD in a failure domain the PG doesn't use (only expansion, or
    the failed OSDs coming back, helps), or eligible OSDs that are all too
    full. In the second case, a remapped PG moving data off one of the
    relief_from OSDs (the full ones, from the previous round's report) onto
    other OSDs isn't pinned: that's what makes room.
    """
    chosen = {} if chosen is None else chosen
    relief_from = set(relief_from)
    osds, pools, pgs = cluster_state['osds'], cluster_state['pools'], cluster_state['pgs']
    def is_in(osd_id):
        return osds.get(osd_id, {}).get('in', 0) != 0
    picker = TargetPicker(cluster_state)
    hard, soft = picker.hard, picker.soft
    used, usable = picker.used, picker.usable
    load, incoming = picker.load, picker.incoming
    domains = pool_failure_domains(cluster_state)
    rule_osds = {pool_id: set(o) for pool_id, o in pool_rule_osds(cluster_state).items()}
    targets = Counter()     # rebuilds headed to each OSD
    degraded = degraded_pgs(pgs)
    pins = {}
    unplaced_pgs = []       # (pgid, shards with no OSD in the up set, OSDs the PG keeps)
    stuck = []              # (pgid, size, OSDs the shard can't go to) the greedy couldn't place

    # Pin every other remapped PG where its data is
    for pgid, pg in pgs.items():
        if pgid in degraded or pg['up'] == pg['acting']:
            continue
        pool_id = int(pgid.split('.')[0])
        bucket_map = domains.get(pool_id)
        items = None
        if not is_relief_move(pg, relief_from):
            items = pin_items(pg, pools[pool_id]['type'] == 'replica', is_in,
                              bucket_map.get if bucket_map is not None else None)
        if items is not None:
            pins[pgid] = items
            continue
        for osd_id in set(pg['up']) - set(pg['acting']) - {CRUSH_ITEM_NONE}:
            if osd_id in osds:      # its backfill goes on; count it
                picker.add(osd_id, shard_bytes(cluster_state, pgid))

    # Degraded PGs: keep what's there, decide which rebuild targets stay
    layouts = {}    # pgid -> (raw, target, [(slot, preferred osd)])
    for pgid in sorted(degraded):
        pg = pgs[pgid]
        state = set(pg['state'])
        if not state & {'active', 'peered'}:
            continue
        pool_id = int(pgid.split('.')[0])
        bucket_of = domains.get(pool_id, {}).get
        size = shard_bytes(cluster_state, pgid)
        raw = unapply_upmap_items(pg['up'], pg['upmaps'], is_in)
        started = bool(state & {'backfilling', 'recovering'})
        up, acting = pg['up'], pg['acting']
        if pools[pool_id]['type'] == 'replica':
            kept = [o for o in acting if o != CRUSH_ITEM_NONE and is_in(o)]
            wanted = [o for o in up if o not in kept and o != CRUSH_ITEM_NONE]
            slots = {('r', n): o for n, o in enumerate(wanted[:max(0, len(up) - len(kept))])}
            fixed = list(kept)
            unplaced = max(0, pools[pool_id]['size'] - len(kept) - len(slots))
        else:
            slots, fixed, unplaced = {}, [], 0
            for i, (u, a) in enumerate(zip(up, acting)):
                if a != CRUSH_ITEM_NONE and is_in(a):
                    fixed.append(a)
                elif u != CRUSH_ITEM_NONE:
                    slots[i] = u
                else:
                    unplaced += 1   # Ceph has no OSD for this shard
        if unplaced:
            unplaced_pgs.append((pgid, unplaced, set(fixed) | set(slots.values())))
        members = set(fixed)
        todo = []
        for slot, osd_id in slots.items():
            set_by_upmap = (osd_id not in raw) if isinstance(slot, tuple) else raw[slot] != osd_id
            keep = (usable(osd_id) and osd_id in rule_osds.get(pool_id, ()) and osd_id not in members
                    and bucket_of(osd_id) not in {bucket_of(o) for o in members}
                    and used(osd_id) <= osds[osd_id]['size'] * hard
                    and (started or set_by_upmap or chosen.get((pgid, slot)) == osd_id))
            if keep:
                members.add(osd_id)
                picker.add(osd_id, size)
                targets[osd_id] += 1
            else:
                todo.append((slot, osd_id))
        layouts[pgid] = (raw, slots, todo)

    # Spread the rest, largest shards first, grouped by the pool rule's
    # failure domain (TargetPicker)
    def groups_for(pool_id):
        rule_id = pools[pool_id]['crush_rule']
        per_osd = get_rule_failure_domain(cluster_state['crush_rules'][rule_id]) in (None, 'osd')
        bucket_of = domains.get(pool_id, {}).get
        return picker.groups(rule_id, rule_osds.get(pool_id, ()), lambda o: None if per_osd else bucket_of(o))

    work = sorted(((shard_bytes(cluster_state, pgid), pgid, slot, preferred)
                   for pgid, (_, _, todo) in layouts.items() for slot, preferred in todo),
                  key=lambda w: (-w[0], w[1], str(w[2])))
    picked = {}
    for size, pgid, slot, preferred in work:
        pool_id = int(pgid.split('.')[0])
        bucket_of = domains.get(pool_id, {}).get
        raw, slots, _ = layouts[pgid]
        others = [o for s, o in slots.items() if s != slot and (pgid, s) not in picked] + \
                 [o for (g, s), o in picked.items() if g == pgid] + \
                 [o for o in pgs[pgid]['acting'] if o != CRUSH_ITEM_NONE and is_in(o)]
        osd_id = picker.pick(groups_for(pool_id), size, others, bucket_of, preferred,
                             allowed=rule_osds.get(pool_id, ()))
        if osd_id is None:
            stuck.append((pgid, size, set(others)))
            continue    # nowhere fits; Ceph's own pick stays
        picked[(pgid, slot)] = osd_id
        chosen[(pgid, slot)] = osd_id
        picker.add(osd_id, size)
        targets[osd_id] += 1

    for pgid, (raw, slots, _) in layouts.items():
        pg = pgs[pgid]
        if pools[int(pgid.split('.')[0])]['type'] == 'replica':
            kept = [o for o in pg['acting'] if o != CRUSH_ITEM_NONE and is_in(o)]
            new = [picked.get((pgid, slot), osd_id) for slot, osd_id in slots.items()]
            if len(kept) + len(new) != len(pg['up']):
                continue
            target = align_replicas(pg['up'], kept + new)
        else:
            target = list(pg['up'])
            for i, a in enumerate(pg['acting']):
                if a != CRUSH_ITEM_NONE and is_in(a):
                    target[i] = a
            for slot, osd_id in slots.items():
                target[slot] = picked.get((pgid, slot), osd_id)
        bucket_of = domains.get(int(pgid.split('.')[0]), {}).get
        if failure_domain_conflicts(target, bucket_of) > failure_domain_conflicts(raw, bucket_of):
            continue    # the mon would cancel every item of the PG
        items = items_for_up(raw, target, is_in)
        if items is not None and sorted(items) != sorted(pg['upmaps']):
            pins[pgid] = items

    # Why the rest can't be placed
    def eligible(pool_id, others):
        """Usable OSDs the pool's rule allows in a failure domain none of others uses, full or not."""
        return picker.eligible(groups_for(pool_id), others, domains.get(pool_id, {}).get)

    report = {'targets': targets, 'no_domain': {}, 'no_room': {}, 'waiting': 0,
              'blocking': set(), 'headroom': {}, 'relief': set()}

    def no_domain(pgid, shards):
        pool_id = int(pgid.split('.')[0])
        rule = cluster_state['crush_rules'][pools[pool_id]['crush_rule']]
        bucket_of = domains.get(pool_id, {}).get
        entry = report['no_domain'].setdefault(pool_id, {
            'pgs': set(), 'shards': 0, 'needed': pools[pool_id]['size'],
            'type': get_rule_failure_domain(rule) or 'osd',
            'domains': len({bucket_of(o) for o in rule_osds.get(pool_id, ()) if usable(o)})})
        entry['pgs'].add(pgid)
        entry['shards'] += shards

    for pgid, shards, others in unplaced_pgs:
        # Each missing shard needs its own free failure domain
        bucket_of = domains.get(int(pgid.split('.')[0]), {}).get
        free = len({bucket_of(o) for o in eligible(int(pgid.split('.')[0]), others)})
        report['waiting'] += min(shards, free)  # down but not out (or CRUSH gave up)
        if shards > free:
            no_domain(pgid, shards - free)
    for pgid, size, others in stuck:
        pool_id = int(pgid.split('.')[0])
        osds_ok = eligible(pool_id, others)
        if not osds_ok:
            no_domain(pgid, 1)
            continue
        entry = report['no_room'].setdefault(pool_id, {'pgs': set(), 'shards': 0, 'bytes': 0, 'osds': set()})
        entry['pgs'].add(pgid)
        entry['shards'] += 1
        entry['bytes'] += size
        entry['osds'] |= osds_ok
        report['blocking'] |= osds_ok
    for pool_id, entry in report['no_room'].items():
        # Data moved off a blocking OSD can go to any failure domain its PG
        # doesn't use. When the pool spans no more domains than it has
        # shards, every PG uses every domain, so only the blocking OSDs' own
        # domains can take it.
        bucket_of = domains.get(pool_id, {}).get
        candidates = [o for o in rule_osds.get(pool_id, ()) if usable(o) and o not in report['blocking']]
        if len({bucket_of(o) for o in rule_osds.get(pool_id, ()) if usable(o)}) <= pools[pool_id]['size']:
            full_domains = {bucket_of(o) for o in entry['osds']}
            candidates = [o for o in candidates if bucket_of(o) in full_domains]
        room = sum(max(0, osds[o]['size'] * soft - used(o)) for o in candidates)
        report['headroom'][pool_id] = room
        if room and entry['bytes'] <= room:
            report['relief'].add(pool_id)
    return pins, report

def is_relief_move(pg, relief_from):
    """Whether a remapped PG moves data off relief_from OSDs and onto none of them."""
    leaving = set(pg['acting']) - set(pg['up']) - {CRUSH_ITEM_NONE}
    arriving = set(pg['up']) - set(pg['acting']) - {CRUSH_ITEM_NONE}
    return bool(leaving & relief_from) and not arriving & relief_from

def format_bytes(n):
    for unit in ('B', 'KiB', 'MiB', 'GiB', 'TiB'):
        if abs(n) < 1024 or unit == 'TiB':
            return f"{n:.1f} {unit}" if unit != 'B' else f"{n:.0f} B"
        n /= 1024

def describe_blockers(report, cluster_state):
    """Lines saying which degraded PGs can't finish recovering, and what it takes."""
    pools, osds = cluster_state['pools'], cluster_state['osds']
    hard = min(cluster_state.get('backfillfull_ratio', 0.90), cluster_state.get('full_ratio', 0.95))
    domains = pool_failure_domains(cluster_state)
    lines = []
    for pool_id, e in sorted(report['no_domain'].items()):
        lines.append(f"{len(e['pgs'])} PG(s) of pool '{pools[pool_id]['name']}' ({pool_id}) can't finish "
                     f"recovering: its CRUSH rule puts each of its {e['needed']} shards in a different {e['type']}, "
                     f"and only {e['domains']} {e['type']}(s) have OSDs that are up and in. {e['shards']} missing "
                     f"shard(s) have nowhere to go until the cluster grows by a {e['type']} (or the failed OSDs "
                     f"come back).")
    for pool_id, e in sorted(report['no_room'].items()):
        bucket_of = domains.get(pool_id, {}).get
        where = sorted({str(bucket_of(o)) for o in e['osds'] if bucket_of(o) is not None})
        place = (f"OSD(s) {', '.join(f'osd.{o}' for o in sorted(e['osds']))}" if len(e['osds']) <= 5 else
                 f"{len(e['osds'])} OSDs" + (f" in {', '.join(where)}" if len(where) <= 5 else ""))
        room = report['headroom'].get(pool_id, 0)
        head = (f"{len(e['pgs'])} PG(s) of pool '{pools[pool_id]['name']}' ({pool_id}) can't finish recovering "
                f"yet: their {e['shards']} missing shard(s) ({format_bytes(e['bytes'])}) can only go to {place}, "
                f"which would pass backfillfull ({hard:.0%})")
        if pool_id in report['relief']:
            lines.append(f"{head}. The pool's other OSDs have room ({format_bytes(room)} below nearfull), so "
                         f"coral lets balancing moves through that take data off those OSDs, and the rebuilds "
                         f"follow as space frees up.")
        else:
            classes = sorted({osds[o].get('device_class') for o in e['osds'] if osds[o].get('device_class')})
            need = (e['bytes'] - room) / hard
            where = f" in {', '.join(where)}" if len(where) <= 5 and room == 0 else ""
            lines.append(f"{head}, and the pool's other OSDs have only {format_bytes(room)} of room below nearfull. "
                         f"Recovery can't finish until about {format_bytes(need)} of capacity is added for this "
                         f"pool{where}" + (f" (device class {', '.join(classes)})" if classes else "") +
                         ", or the failed OSDs come back, data is deleted, or backfillfull_ratio is raised.")
    return lines

def announce_blockers(report, cluster_state):
    """Print describe_blockers() on stdout; red when only expansion helps."""
    for line in describe_blockers(report, cluster_state):
        color = YELLOW if "lets balancing moves through" in line else RED
        print(f"{color}WARNING: {line}{RESET}")

def announce_waiting_pins(pins, is_dryrun):
    """Tell the user (on stdout) about PGs pinned out of backfill_wait."""
    if is_dryrun:
        print(f"{YELLOW}NOTE: {len(pins)} PG(s) are waiting in backfill_wait. With --apply, coral first pins them "
              f"to the OSDs that hold their data now (like upmap-remapped), so they stop waiting, and plans from "
              f"there: they move one shard at a time once a backfill slot is free. The plan below assumes "
              f"the pins.{RESET}")
    else:
        print(f"{YELLOW}NOTE: pinned {len(pins)} PG(s) that were waiting in backfill_wait to the OSDs that hold "
              f"their data now (like upmap-remapped). Coral moves them one shard at a time once a backfill "
              f"slot is free.{RESET}")

def setup_logging(log_file, is_preview=False):
    logger = logging.getLogger('Coral')
    logger.setLevel(logging.DEBUG)

    if not logger.handlers:
        # Suppress logging output in preview mode
        if is_preview:
            logger.addHandler(logging.NullHandler())
            return logger

        formatter = logging.Formatter('%(asctime)s - %(levelname)s - %(message)s')

        # File handler
        try:
            fh = logging.FileHandler(log_file)
            fh.setLevel(logging.DEBUG)
            fh.setFormatter(formatter)
            logger.addHandler(fh)
        except PermissionError:
            print(f"{YELLOW}Warning: Could not open {log_file} for writing.  File logging disabled.{RESET}")

        # Console handler
        ch = logging.StreamHandler(sys.stdout)
        ch.setLevel(logging.INFO)
        ch.setFormatter(formatter)
        logger.addHandler(ch)

    return logger

class CephCommandError(Exception):
    """A Ceph query failed or returned something that isn't JSON."""

def mon_json(cluster, prefix, **args):
    """Run a read-only mon command and return its parsed JSON output."""
    cmd = {'prefix': prefix, **args, 'format': 'json'}
    ret, output, errs = cluster.mon_command(json.dumps(cmd), b'', timeout=5)
    if ret != 0:
        raise CephCommandError(f"'ceph {prefix}' failed ({ret}): {errs}")
    try:
        return json.loads(output.decode('utf-8'))
    except ValueError as e:
        raise CephCommandError(f"'ceph {prefix}' returned output that isn't JSON: {e}") from None

class PreflightError(Exception):
    """Something would fight or undo coral's changes; stop instead of applying them."""

# Flags that stop backfill of PGs that are only misplaced, i.e. every move coral makes
BACKFILL_BLOCKING_FLAGS = {'norebalance', 'nobackfill'}

# Releases older than luminous, which can't decode pg_upmap_items
PRE_LUMINOUS = {'argonaut', 'bobtail', 'cuttlefish', 'dumpling', 'emperor', 'firefly', 'giant',
                'hammer', 'infernalis', 'jewel', 'kraken'}

BALANCER_ON = ("The mgr balancer is active and would fight coral's changes. "
               "Turn it off with 'ceph balancer off' while coral runs.")

def osd_flags(osd_dump):
    """The cluster-wide OSD flags (noout, norebalance, ...) from osd dump."""
    flags = {f for f in osd_dump.get('flags', '').split(',') if f}
    flags.update(osd_dump.get('flags_set', []))
    return flags

def balancer_active(cluster):
    """Whether the mgr balancer is on, or None if that couldn't be checked."""
    cmd = {'prefix': 'balancer status', 'format': 'json'}
    ret, output, errs = cluster.mgr_command(json.dumps(cmd), b'', timeout=5)
    if ret != 0:
        return None
    try:
        return bool(json.loads(output.decode('utf-8'))['active'])
    except (ValueError, KeyError, TypeError, AttributeError):
        return None

def check_balancer_off(cluster):
    """Stop if someone turned the mgr balancer on while coral is running."""
    if balancer_active(cluster):
        raise PreflightError(BALANCER_ON)

def preflight_checks(cluster, osd_dump):
    """(errors, warnings) about the cluster before coral changes anything.
    Errors stop --apply; warnings are things the user should know about."""
    errors, warnings = [], []
    active = balancer_active(cluster)
    if active:
        errors.append(BALANCER_ON)
    elif active is None:
        warnings.append("Couldn't check whether the mgr balancer is on ('ceph balancer status'). "
                        "If it is, turn it off with 'ceph balancer off': it would fight coral's changes.")
    client = osd_dump.get('require_min_compat_client', '')
    if client in PRE_LUMINOUS:
        errors.append(f"require_min_compat_client is {client}, but upmap needs luminous or later. Check that "
                      f"no older clients are connected ('ceph features'), then run "
                      f"'ceph osd set-require-min-compat-client luminous'.")
    flags = osd_flags(osd_dump)
    for flag in sorted(flags & BACKFILL_BLOCKING_FLAGS):
        warnings.append(f"The {flag} flag is set, so no data moves. With --apply, coral starts no new "
                        f"changes while it's set ('ceph osd unset {flag}').")
    if 'norecover' in flags:
        warnings.append("The norecover flag is set: degraded PGs won't recover, and coral only steps a PG "
                        "once it's active+clean ('ceph osd unset norecover').")
    return errors, warnings

def print_preflight(errors, warnings, logger):
    """Show pre-flight problems on stdout (even with --preview) and in the log file."""
    for msg in errors:
        print(f"{RED}ERROR: {msg}{RESET}")
        logger.debug(f"Pre-flight error: {msg}")
    for msg in warnings:
        print(f"{YELLOW}WARNING: {msg}{RESET}")
        logger.debug(f"Pre-flight warning: {msg}")

# Consecutive failed rounds (a query to the mons failed) before giving up
MAX_FAILED_ROUNDS = 5

# Seconds between rounds while holding a split: each pgp_num step waits for
# coral to pin the PGs it remapped
SPLIT_INTERVAL = 10

def get_pg_dump(cluster):
    return mon_json(cluster, 'pg dump')

def get_pg_states(cluster, logger, osd_dump):
    """{pgid: {up, acting, state, acting_primary, upmaps}} from 'pg dump
    pgs_brief', a small fraction of a full pg dump, for rounds that only pin
    PGs. num_bytes is 0. Falls back to the full dump if the brief one isn't
    available or has an unexpected shape.
    """
    try:
        brief = mon_json(cluster, 'pg dump', dumpcontents=['pgs_brief'])
    except CephCommandError:
        brief = None
    stats = brief.get('pg_stats') if isinstance(brief, dict) else brief
    if not isinstance(stats, list) or not all(isinstance(pg, dict) and {'pgid', 'up', 'acting', 'state'} <= set(pg)
                                              for pg in stats):
        logger.debug("'pg dump pgs_brief' unavailable; using the full pg dump")
        return parse_pg_info(get_pg_dump(cluster), osd_dump)
    pgs = {pg['pgid']: {'up': list(pg['up']), 'acting': list(pg['acting']), 'state': pg['state'].split('+'),
                        'acting_primary': pg.get('acting_primary'), 'num_bytes': 0, 'upmaps': []}
           for pg in stats}
    for upmap in osd_dump.get('pg_upmap_items', []):
        if upmap['pgid'] in pgs:
            pgs[upmap['pgid']]['upmaps'] = [(m['from'], m['to']) for m in upmap['mappings']]
    return pgs

def read_cluster(cluster, osd_dump=None):
    """Every query cluster_state is built from, each read once:
    {osd_dump, pg_dump, crush_tree, crush_rule_dump, ec_profiles}.

    Pass osd_dump to build on one already read (e.g. the one a round checked
    its fingerprint against). ec_profiles is {name: profile} for the
    profiles the EC pools use, from the osd dump when it carries them.
    """
    if osd_dump is None:
        osd_dump = get_osd_dump(cluster)
    profiles = osd_dump.get('erasure_code_profiles') or {}
    ec_profiles = {}
    for pool in osd_dump['pools']:
        name = pool.get('erasure_code_profile')
        if pool['type'] == 3 and name not in ec_profiles:
            ec_profiles[name] = profiles.get(name) or mon_json(cluster, 'osd erasure-code-profile get', name=name)
    return {
        'osd_dump': osd_dump,
        # by far the largest query
        'pg_dump': get_pg_dump(cluster),
        # --show-shadow includes the device-class shadow buckets (e.g.
        # 'default~hdd') that class-scoped rules' `take` steps reference
        'crush_tree': mon_json(cluster, 'osd crush tree', shadow='--show-shadow'),
        'crush_rule_dump': mon_json(cluster, 'osd crush rule dump'),
        'ec_profiles': ec_profiles,
    }

def get_cluster_state(cluster, logger, osd_dump=None):
    """Read the cluster (read_cluster()) and build cluster_state from it."""
    return build_cluster_state(read_cluster(cluster, osd_dump), logger)

def build_cluster_state(snapshot, logger):
    """cluster_state from one read_cluster() snapshot. Its 'fingerprint' is
    plan_fingerprint() of the same osd dump, so a plan made from this state
    is re-planned if the OSD map has changed since."""
    osd_dump, pg_dump, crush_tree = snapshot['osd_dump'], snapshot['pg_dump'], snapshot['crush_tree']
    cluster_state = {
        'osds': parse_osd_info(osd_dump, crush_tree, pg_dump),
        'pgs': parse_pg_info(pg_dump, osd_dump),
        'pools': parse_pool_info(osd_dump, snapshot['ec_profiles']),
        'crush_rules': parse_crush_rules(snapshot['crush_rule_dump'], crush_tree, logger),
        'osd_bucket_maps': parse_osd_bucket_maps(snapshot['crush_rule_dump'], crush_tree),
        'backfillfull_ratio': parse_backfillfull_ratio(osd_dump, logger),
        'nearfull_ratio': parse_nearfull_ratio(osd_dump, logger),
        'full_ratio': osd_dump.get('full_ratio', 0.95),
        'fingerprint': plan_fingerprint(osd_dump),
        'upmap_queue': {},
    }
    calculate_pg_distribution(cluster_state, logger)
    return cluster_state

def parse_osd_info(osd_dump, crush_tree, pg_dump):
    """{osd: {up, in, crush_weight, size, used, device_class, crush_location}}."""
    osd_info = {}
    for osd in osd_dump['osds']:
        osd_id = osd['osd']
        osd_info[osd_id] = {
            'up': osd['up'],
            'in': osd['in']
        }

    # Each OSD's size and raw usage come from the per-OSD stats in 'pg dump'.
    # An OSD that hasn't reported stats (e.g. down since the mgr started) has
    # no entry; treat it as size 0.
    osd_stats = {s['osd']: s for s in pg_dump['pg_map'].get('osd_stats', [])}

    # An OSD can be in the OSD map without a CRUSH location (e.g. destroyed
    # and unlinked from CRUSH but not yet removed), or in CRUSH but missing
    # from the OSD map. Give every OSD the same fields either way: no CRUSH
    # location means weight 0 and no device class. The CRUSH weight and
    # device class come from the OSD nodes of the CRUSH tree; the
    # --show-shadow tree lists each OSD once per tree it's in, with the same
    # values each time.
    crush_osds = {}
    for node in crush_tree.get('nodes', []):
        if node.get('type') == 'osd':
            crush_osds[node['id']] = node
    locations = crush_locations(crush_tree)
    for osd_id in set(osd_info) | set(crush_osds):
        info = osd_info.setdefault(osd_id, {'up': 0, 'in': 0})
        node = crush_osds.get(osd_id, {})
        stats = osd_stats.get(osd_id, {})
        info['crush_weight'] = node.get('crush_weight', 0.0)
        info['size'] = stats.get('kb', 0) * 1024
        if 'kb_used' in stats:
            info['used'] = stats['kb_used'] * 1024
        info['device_class'] = node.get('device_class', '')
        info['crush_location'] = locations.get(osd_id, {})

    return osd_info

def crush_locations(crush_tree):
    """{osd: {bucket type: bucket name}} for every bucket above each OSD (host,
    rack, root, ...), skipping the device-class shadow buckets ('host0~hdd')."""
    real_nodes = {n['id']: n for n in crush_tree.get('nodes', []) if '~' not in n['name']}
    parent_of = {}
    for node in real_nodes.values():
        for child_id in node.get('children', []):
            parent_of[child_id] = node['id']
    locations = {}
    for node in real_nodes.values():
        if node.get('type') != 'osd':
            continue
        location = {}
        cur = node['id']
        while cur in parent_of and parent_of[cur] in real_nodes:
            cur = parent_of[cur]
            parent = real_nodes[cur]
            location.setdefault(parent.get('type'), parent['name'])
        locations[node['id']] = location
    return locations

def parse_pg_info(pg_dump, osd_dump):
    """{pgid: {up, acting, state, acting_primary, num_bytes, upmaps}}: the up/acting
    sets, state and size from 'pg dump', the upmap items from the osd dump."""
    pg_info = {}
    for pg in pg_dump['pg_map']['pg_stats']:
        pg_info[pg['pgid']] = {
            'up': pg['up'].copy(),
            'acting': pg['acting'].copy(),
            'state': pg['state'].split('+'),
            'acting_primary': pg.get('acting_primary'),
            'num_bytes': pg['stat_sum']['num_bytes'],
            'upmaps': []
        }

    for upmap in osd_dump['pg_upmap_items']:
        pg_info[upmap['pgid']]['upmaps'] = [(mapping['from'], mapping['to']) for mapping in upmap['mappings']]

    return pg_info

def parse_pool_info(osd_dump, ec_profiles):
    """{pool_id: {name, type, crush_rule, pgs, size, k, m}}. ec_profiles is
    {name: profile} (read_cluster()), for the EC pools' k and m."""
    POOL_TYPE_NAMES = {1: 'replica', 3: 'erasure'}

    # Name, type (replica/erasure), pg count, crush rule, and size (replica count/erasure coding shards) for each pool.
    # 'osd dump' carries the same per-pool objects as 'osd pool ls detail' (keyed 'pool' instead of 'pool_id').
    pool_info = {}
    for pool in osd_dump['pools']:
        pool_id = pool['pool']
        pool_info[pool_id] = {
            'name': pool['pool_name'],
            'type': POOL_TYPE_NAMES[pool['type']],
            'crush_rule': pool['crush_rule'],
            'pgs': pool['pg_num'],
            'size': pool['size']
        }

        # For erasure coded pools, k/m come from the pool's profile
        if POOL_TYPE_NAMES[pool['type']] == 'erasure':
            ec_profile = ec_profiles[pool['erasure_code_profile']]

            pool_info[pool_id]['k'] = int(ec_profile['k'])
            pool_info[pool_id]['m'] = int(ec_profile['m'])

    return pool_info

def get_osds_in_bucket(bucket_id, nodes):
    node = nodes.get(bucket_id)
    if node is None:
        return set()
    if node.get('type') == 'osd':
        return {node['id']}
    osds = set()
    for child_id in node.get('children', []):
        osds.update(get_osds_in_bucket(child_id, nodes))
    return osds

def parse_crush_rules(crush_rule_dump, crush_tree, logger):
    """{rule_id: {name, type, steps, valid_osds}}, resolving the OSDs each rule
    can target from the --show-shadow tree (class-scoped rules take shadow
    buckets such as 'default~hdd')."""
    nodes = {n['id']: n for n in crush_tree.get('nodes', [])}
    name_to_id = {n['name']: n['id'] for n in crush_tree.get('nodes', [])}

    crush_rules = {}
    for rule in crush_rule_dump:
        valid_osds = set()
        for step in rule['steps']:
            if step.get('op') != 'take':
                continue
            item_name = step.get('item_name')
            bucket_id = name_to_id.get(item_name)
            if bucket_id is None:
                logger.warning(f"CRUSH rule {rule['rule_name']!r} references unknown bucket {item_name!r}")
                continue
            valid_osds.update(get_osds_in_bucket(bucket_id, nodes))

        crush_rules[rule['rule_id']] = {
            'name': rule['rule_name'],
            'type': rule.get('type'),       # 1 replicated, 3 erasure
            'steps': rule['steps'],
            'valid_osds': sorted(valid_osds),
        }

    return crush_rules

def parse_backfillfull_ratio(osd_dump, logger):
    # The cluster's backfillfull ratio: the max percentage full an OSD can be
    backfillfull_ratio = osd_dump.get('backfillfull_ratio')
    if backfillfull_ratio is None:
        logger.warning("backfillfull_ratio not found in the 'osd dump'. Defaulting to 0.95")
        backfillfull_ratio = 0.95
    logger.debug(f"Cluster backfillfull_ratio is {backfillfull_ratio}")

    return backfillfull_ratio

def parse_nearfull_ratio(osd_dump, logger):
    # OSDs at or above this ratio get their data moved off first
    nearfull_ratio = osd_dump.get('nearfull_ratio')
    if nearfull_ratio is None:
        logger.warning("nearfull_ratio not found in the 'osd dump'. Defaulting to 0.85")
        nearfull_ratio = 0.85
    logger.debug(f"Cluster nearfull_ratio is {nearfull_ratio}")

    return nearfull_ratio

def osd_utilization(pg_dump):
    """{osd: used fraction} from the per-OSD stats in 'pg dump'."""
    return {s['osd']: s.get('kb_used', 0) / s['kb']
            for s in pg_dump['pg_map'].get('osd_stats', []) if s.get('kb')}

def shard_bytes(cluster_state, pgid):
    """Bytes one OSD holds for pgid: the whole PG for replicas, num_bytes / k for an EC shard."""
    pool = cluster_state['pools'][int(pgid.split('.')[0])]
    num_bytes = cluster_state['pgs'][pgid]['num_bytes']
    return num_bytes if pool['type'] == 'replica' else num_bytes / pool['k']

def fits_below_backfillfull(cluster_state, osd_id, pgid):
    """True if one more shard of pgid keeps osd_id's projected usage within
    backfillfull_ratio. Ceph refuses backfill onto an OSD past that ratio
    (backfill_toofull), so planning such a move would just stall."""
    ratio = cluster_state.get('backfillfull_ratio')
    if ratio is None:
        return True
    size = cluster_state['osds'][osd_id].get('size', 0)
    if not size:
        return False
    return projected_usage(cluster_state, osd_id) + shard_bytes(cluster_state, pgid) <= size * ratio

def projected_usage(cluster_state, osd_id):
    """Bytes osd_id will hold once the plan's backfill completes."""
    osd = cluster_state['osds'][osd_id]
    if 'used' in osd:
        # Raw usage today (includes BlueStore overhead, omap, ...) plus the
        # net data the plan moves onto the OSD
        return osd['used'] + osd['future_usage'] - osd['current_usage']
    return osd['future_usage']

def is_past_backfillfull(cluster_state, osd_id):
    ratio = cluster_state.get('backfillfull_ratio')
    size = cluster_state['osds'][osd_id].get('size', 0)
    return ratio is not None and size > 0 and projected_usage(cluster_state, osd_id) > size * ratio

def get_rule_failure_domain(rule):
    """Return the bucket type that is the failure domain for a CRUSH rule

    Get the last choose/chooseleaf step before an emit in the CRUSH rule.
    """

    last_step = None
    for step in rule.get('steps', []):
        op = step.get('op', '')
        if op.startswith('chooseleaf_') or op.startswith('choose_'):
            last_step = step['type']

    return last_step

def parse_osd_bucket_maps(crush_rule_dump, crush_tree):
    """Build failure-domain (rack/host/etc.) -> OSDs mappings

    For each failure-domain type referenced by a CRUSH rule, and each bucket
    type in the (--show-shadow) CRUSH tree, walk the tree and record which
    OSDs are underneath it.
    """
    crush_rules = {}
    for rule in crush_rule_dump:
        crush_rules[rule['rule_id']] = {
            'name': rule['rule_name'],
            'steps': rule['steps']
        }

    # Get the failure-domain for each CRUSH rule
    failure_domain_types = []
    for rule in crush_rules.values():
        failure_domain = get_rule_failure_domain(rule)
        if failure_domain not in failure_domain_types:
            failure_domain_types.append(failure_domain)

    # Skip the device-class shadow buckets (e.g. 'host0~hdd'). Each OSD sits
    # under both its real bucket and a shadow copy of it; only the real
    # buckets name the failure domains. Ceph doesn't allow '~' in bucket
    # names, so it reliably marks a shadow bucket.
    real_nodes = [n for n in crush_tree.get('nodes', []) if '~' not in n['name']]

    # Every bucket type in the tree too (rack, row, ...), not just the rules'
    # failure domains: a failure-domain change targets one no rule uses yet
    for node in real_nodes:
        if node.get('type') not in ('osd', None) and node['type'] not in failure_domain_types:
            failure_domain_types.append(node['type'])

    # Create a mapping of all CRUSH IDs to their parent IDs
    nodes = {n['id']: n for n in real_nodes}
    parent_of = {}
    for node in real_nodes:
        for child_id in node.get('children', []):
            parent_of[child_id] = node['id']

    bucket_maps = {}
    for failure_domain_type in failure_domain_types:
        m = {}
        for node in nodes.values():
            # We only care about OSDs, so skip the others
            if node.get('type') != 'osd':
                continue
            # An OSD-level failure domain treats each OSD as its own bucket —
            # there's no enclosing 'osd' ancestor to walk up to.
            if failure_domain_type == 'osd':
                m[node['id']] = node['name']
                continue
            cur = node['id']
            while cur in parent_of:
                pid = parent_of[cur]
                parent = nodes.get(pid, {})
                if parent.get('type') == failure_domain_type:
                    m[node['id']] = parent['name']
                    break
                cur = pid
        bucket_maps[failure_domain_type] = m

    return bucket_maps

def calculate_pg_distribution(cluster_state, logger):
    logger.debug("Calculating target PG distribution per OSD per pool")

    for osd_id in cluster_state['osds']:
        cluster_state['osds'][osd_id]['target_pgs_by_pool'] = {}

    for pool_id, pool in cluster_state['pools'].items():
        valid_osds = cluster_state['crush_rules'][pool['crush_rule']]['valid_osds']

        # Treat OSDs that are marked OUT, or that have a negligible CRUSH
        # weight, as zero so they neither receive PGs nor pull share away from
        # the in-cluster OSDs that will actually host the data.
        weights = {}
        for osd_id in valid_osds:
            osd = cluster_state['osds'][osd_id]
            if not osd.get('in'):
                weights[osd_id] = 0.0
                continue
            w = osd['crush_weight']
            weights[osd_id] = w if w >= 0.0001 else 0.0
        bucket_map = cluster_state.get('osd_bucket_maps', {}).get(get_rule_failure_domain(
            cluster_state['crush_rules'][pool['crush_rule']]), {})
        ideals = capped_ideals(weights, bucket_map, pool['pgs'], pool['size'])

        for osd_id, ideal in ideals.items():
            cluster_state['osds'][osd_id]['target_pgs_by_pool'][pool_id] = (
                math.floor(ideal + 1e-9),
                math.ceil(ideal - 1e-9),
            )

def capped_ideals(weights, bucket_map, pg_num, size):
    """{osd: ideal shard count} for one pool: a CRUSH-weight share of
    pg_num * size, except that a failure domain can hold at most one shard of
    each PG.

    A domain whose weight share is more than pg_num shards gets exactly
    pg_num, split among its OSDs by weight, and the shards it can't take are
    shared among the other domains by weight (repeated until no domain is
    over). Without this, OSDs in an oversized domain get targets they can
    never reach, and the overflow lands on other OSDs unplanned.
    """
    domain_of = {o: bucket_map.get(o, ('osd', o)) for o in weights}
    domain_weight = defaultdict(float)
    for osd_id, weight in weights.items():
        domain_weight[domain_of[osd_id]] += weight
    capped = set()
    while True:
        open_weight = sum(w for d, w in domain_weight.items() if d not in capped)
        open_shards = pg_num * size - pg_num * len(capped)
        if open_weight <= 0:
            break
        over = {d for d, w in domain_weight.items()
                if d not in capped and w > 0 and w / open_weight * open_shards > pg_num}
        if not over:
            break
        capped |= over
    ideals = {}
    for osd_id, weight in weights.items():
        domain = domain_of[osd_id]
        if weight <= 0:
            ideals[osd_id] = 0.0
        elif domain in capped:
            ideals[osd_id] = pg_num * weight / domain_weight[domain]
        else:
            ideals[osd_id] = weight / open_weight * open_shards
    return ideals

# Loop through each pg in a pool and add the appropriate amount to each OSD
def calculate_usage(cluster_state, logger):
    logger.debug("Calculating current and future usage for each OSD")

    # Initialize current/future usage for every OSD in the cluster
    for osd in cluster_state['osds']:
        cluster_state['osds'][osd]['current_usage'] = 0
        cluster_state['osds'][osd]['current_pgs'] = 0
        cluster_state['osds'][osd]['current_pgs_by_pool'] = {}
        cluster_state['osds'][osd]['future_usage'] = 0
        cluster_state['osds'][osd]['future_pgs'] = 0
        cluster_state['osds'][osd]['future_pgs_by_pool'] = {}

    for pool in cluster_state['pools']:
        if cluster_state['pools'][pool]['type'] == 'replica':
            replica = True
        else:
            replica = False

        for pg in cluster_state['pgs']:
            if not pg.startswith(f"{pool}."):
                continue

            # Calculate current usage
            for osd in cluster_state['pgs'][pg]['acting']:
                # Skip non-existent OSDs
                if osd == CRUSH_ITEM_NONE:
                    continue

                if replica:
                    cluster_state['osds'][osd]['current_usage'] += cluster_state['pgs'][pg]['num_bytes']
                else:
                    cluster_state['osds'][osd]['current_usage'] += cluster_state['pgs'][pg]['num_bytes'] / cluster_state['pools'][pool]['k']
                cluster_state['osds'][osd]['current_pgs'] += 1
                cluster_state['osds'][osd]['current_pgs_by_pool'][pool] = \
                    cluster_state['osds'][osd]['current_pgs_by_pool'].get(pool, 0) + 1

            # Calculate future usage
            for osd in cluster_state['pgs'][pg]['up']:
                # Skip non-existent OSDs
                if osd == CRUSH_ITEM_NONE:
                    continue

                if replica:
                    cluster_state['osds'][osd]['future_usage'] += cluster_state['pgs'][pg]['num_bytes']
                else:
                    cluster_state['osds'][osd]['future_usage'] += cluster_state['pgs'][pg]['num_bytes'] / cluster_state['pools'][pool]['k']
                cluster_state['osds'][osd]['future_pgs'] += 1
                cluster_state['osds'][osd]['future_pgs_by_pool'][pool] = \
                    cluster_state['osds'][osd]['future_pgs_by_pool'].get(pool, 0) + 1

def queue_upmap_mapping_removal(cluster_state, pgid, mapping, logger):
    logger.debug(f"Queueing upmap mapping removal for {pgid}: Removing {mapping} from {cluster_state['pgs'][pgid]['upmaps']}")

    from_osd, to_osd = mapping
    pool_id = int(pgid.split('.')[0])
    pool = cluster_state['pools'][pool_id]
    num_bytes = cluster_state['pgs'][pgid]['num_bytes']
    # Each EC shard only holds num_bytes / k; replica shards hold the full PG
    per_osd_bytes = num_bytes if pool['type'] == 'replica' else num_bytes / pool['k']

    upmaps = cluster_state['pgs'][pgid]['upmaps']
    old_items = list(upmaps)
    upmaps.remove(mapping)
    update_upmap_roles(cluster_state, pgid, old_items, upmaps)

    # Reflect the restored placement in the up set so later passes (e.g.
    # balance_off_target_osds) see the PG back on from_osd, not on to_osd.
    # The redirect replaced from_osd in place, so restore it in the same slot.
    up = cluster_state['pgs'][pgid]['up']
    for i, osd in enumerate(up):
        if osd == to_osd:
            up[i] = from_osd
            break

    cluster_state['osds'][from_osd]['future_usage'] += per_osd_bytes
    cluster_state['osds'][from_osd]['future_pgs'] += 1
    cluster_state['osds'][from_osd]['future_pgs_by_pool'][pool_id] = \
        cluster_state['osds'][from_osd]['future_pgs_by_pool'].get(pool_id, 0) + 1
    cluster_state['osds'][to_osd]['future_usage'] -= per_osd_bytes
    cluster_state['osds'][to_osd]['future_pgs'] -= 1
    cluster_state['osds'][to_osd]['future_pgs_by_pool'][pool_id] = \
        cluster_state['osds'][to_osd]['future_pgs_by_pool'].get(pool_id, 0) - 1
    cluster_state['upmap_queue'][pgid] = cluster_state['pgs'][pgid]['upmaps']

def items_after_addition(upmaps, mapping):
    """Return a PG's upmap items after adding mapping (from_osd, to_osd).

    If from_osd is already the destination of an existing item, we'd produce
    an invalid set like [(X, from_osd), (from_osd, to_osd)] — Ceph rejects
    mappings where the same OSD appears as both source and destination.
    Collapse the chain X -> from_osd -> to_osd into a single X -> to_osd
    (or drop the item entirely when X == to_osd, since the redirect cancels).
    """
    from_osd, to_osd = mapping
    items = list(upmaps)
    chained = next((m for m in items if m[1] == from_osd), None)
    if chained is not None:
        items.remove(chained)
        if chained[0] != to_osd:
            items.append((chained[0], to_osd))
    else:
        items.append(mapping)
    return items

def count_upmap_roles(roles, pgid, items, sign):
    pool_id = int(pgid.split('.')[0])
    for from_osd, to_osd in items:
        roles[(pool_id, to_osd)][0] += sign
        roles[(pool_id, from_osd)][1] += sign

def get_upmap_roles(cluster_state):
    """(pool_id, osd_id) -> [upmap items moving data onto it, items moving data off it].

    Built from the current upmaps on first use, then kept current by
    queue_upmap_mapping_addition()/queue_upmap_mapping_removal().
    """
    roles = cluster_state.get('upmap_roles')
    if roles is None:
        roles = defaultdict(lambda: [0, 0])
        for pgid, pg in cluster_state['pgs'].items():
            count_upmap_roles(roles, pgid, pg['upmaps'], 1)
        cluster_state['upmap_roles'] = roles
    return roles

def update_upmap_roles(cluster_state, pgid, old_items, new_items):
    roles = cluster_state.get('upmap_roles')
    if roles is None:
        return
    count_upmap_roles(roles, pgid, old_items, -1)
    count_upmap_roles(roles, pgid, new_items, 1)

def would_mix_roles(cluster_state, pgid, mapping):
    """True if adding mapping would leave either OSD with upmaps moving data
    both onto and off it in the PG's pool.

    Such pairs just shuffle data through the OSD: X -> osd on one PG and
    osd -> Y on another is better expressed as X -> Y. Moving a PG off an OSD
    it was itself redirected onto is fine — the chain collapses (see
    items_after_addition()), so the OSD loses that role rather than gaining one.
    """
    roles = get_upmap_roles(cluster_state)
    pool_id = int(pgid.split('.')[0])
    old_items = cluster_state['pgs'][pgid]['upmaps']
    delta = defaultdict(lambda: [0, 0])
    count_upmap_roles(delta, pgid, old_items, -1)
    count_upmap_roles(delta, pgid, items_after_addition(old_items, mapping), 1)
    for osd_id in mapping:
        onto = roles[(pool_id, osd_id)][0] + delta[(pool_id, osd_id)][0]
        off = roles[(pool_id, osd_id)][1] + delta[(pool_id, osd_id)][1]
        if onto > 0 and off > 0:
            return True
    return False

def rebuild_upmaps(cluster_state, logger):
    """Simulate removing every upmap, then re-add only the existing ones that help.

    Undoing each PG's upmap items (last first, the reverse of how Ceph applies
    them) recovers the placement CRUSH computes without any upmaps. From there,
    an existing item is kept only if it moves a PG from an OSD over its target
    toward one under it, using the same test balance_off_target_osds() uses for
    new moves, and doesn't leave an OSD with upmaps moving data both onto and
    off it in the same pool. Items not kept are dropped, so their PGs go back
    to where CRUSH puts them; balance_off_target_osds() then fills in the rest.
    """
    osds = cluster_state['osds']
    pgs = cluster_state['pgs']

    # Undo every item. Ceph applies an item only if from_osd is in the set,
    # to_osd isn't, and to_osd isn't out; one it skipped left the set alone,
    # so there's nothing to undo — it's just dropped.
    for pgid, pg in pgs.items():
        pg['original_upmaps'] = list(pg['upmaps'])
        pg['original_up'] = list(pg['up'])
        for from_osd, to_osd in reversed(pg['original_upmaps']):
            if to_osd in pg['up'] and from_osd not in pg['up'] and osds.get(to_osd, {}).get('in', 1):
                queue_upmap_mapping_removal(cluster_state, pgid, (from_osd, to_osd), logger)
            else:
                logger.debug(f"Dropping inactive upmap {pgid}: ({from_osd} -> {to_osd})")
                old_items = list(pg['upmaps'])
                pg['upmaps'].remove((from_osd, to_osd))
                update_upmap_roles(cluster_state, pgid, old_items, pg['upmaps'])
                cluster_state['upmap_queue'][pgid] = pg['upmaps']
    cluster_state['upmap_roles'] = None
    get_upmap_roles(cluster_state)

    rules = {}
    for pool_id, pool in cluster_state['pools'].items():
        rule = cluster_state['crush_rules'][pool['crush_rule']]
        rules[pool_id] = (set(rule['valid_osds']),
                          cluster_state['osd_bucket_maps'].get(get_rule_failure_domain(rule), {}))

    def target(osd_id, pool_id):
        return osds[osd_id]['target_pgs_by_pool'].get(pool_id, (0, 0))

    def count(osd_id, pool_id):
        return osds[osd_id]['future_pgs_by_pool'].get(pool_id, 0)

    def is_helpful(pgid, from_osd, to_osd):
        pool_id = int(pgid.split('.')[0])
        valid_osds, bucket_map = rules[pool_id]
        up = pgs[pgid]['up']
        if to_osd not in valid_osds or from_osd not in up or to_osd in up:
            return False
        from_floor, from_ceil = target(from_osd, pool_id)
        to_floor, to_ceil = target(to_osd, pool_id)
        from_count, to_count = count(from_osd, pool_id), count(to_osd, pool_id)
        # Both ends stay in range, and the move fixes an imbalance
        if not (from_count > from_floor and to_count < to_ceil):
            return False
        if not (from_count > from_ceil or to_count < to_floor):
            return False
        peer_buckets = {bucket_map.get(o) for o in up if o != from_osd and o != CRUSH_ITEM_NONE}
        if bucket_map.get(to_osd) in peer_buckets:
            return False
        if not fits_below_backfillfull(cluster_state, to_osd, pgid):
            return False
        return not would_mix_roles(cluster_state, pgid, (from_osd, to_osd))

    def benefit(candidate):
        pgid, (from_osd, to_osd) = candidate
        pool_id = int(pgid.split('.')[0])
        return ((count(from_osd, pool_id) - target(from_osd, pool_id)[1]) +
                (target(to_osd, pool_id)[0] - count(to_osd, pool_id)))

    # Keep the most helpful items first. Keeping one changes the counts, so
    # make further passes until a pass keeps nothing.
    candidates = [(pgid, m) for pgid, pg in pgs.items() for m in pg['original_upmaps']]
    total = len(candidates)
    while candidates:
        candidates.sort(key=benefit, reverse=True)
        remaining = []
        for pgid, (from_osd, to_osd) in candidates:
            if is_helpful(pgid, from_osd, to_osd):
                logger.debug(f"Keeping existing upmap {pgid}: ({from_osd} -> {to_osd})")
                queue_upmap_mapping_addition(cluster_state, pgid, (from_osd, to_osd), logger)
            else:
                remaining.append((pgid, (from_osd, to_osd)))
        if len(remaining) == len(candidates):
            break
        candidates = remaining

    # Dropping an item sends its PG back to the OSD CRUSH picked. If that
    # leaves an OSD past backfillfull_ratio, restore dropped items that moved
    # data off it — largest PGs first — until it fits again, whether or not
    # they're "helpful" by PG count.
    restored = 0
    for pgid, (from_osd, to_osd) in sorted(candidates, key=lambda c: -shard_bytes(cluster_state, c[0])):
        if not is_past_backfillfull(cluster_state, from_osd):
            continue
        pool_id = int(pgid.split('.')[0])
        valid_osds, bucket_map = rules[pool_id]
        up = pgs[pgid]['up']
        if to_osd not in valid_osds or from_osd not in up or to_osd in up:
            continue
        peer_buckets = {bucket_map.get(o) for o in up if o != from_osd and o != CRUSH_ITEM_NONE}
        if bucket_map.get(to_osd) in peer_buckets:
            continue
        if not fits_below_backfillfull(cluster_state, to_osd, pgid):
            continue
        if would_mix_roles(cluster_state, pgid, (from_osd, to_osd)):
            continue
        logger.debug(f"Keeping existing upmap {pgid}: ({from_osd} -> {to_osd}) so osd.{from_osd} stays under backfillfull")
        queue_upmap_mapping_addition(cluster_state, pgid, (from_osd, to_osd), logger)
        candidates.remove((pgid, (from_osd, to_osd)))
        restored += 1

    logger.info(f"Kept {total - len(candidates)} of {total} existing upmap items"
                + (f" ({restored} to keep OSDs under backfillfull)" if restored else ""))
    for pgid, (from_osd, to_osd) in candidates:
        logger.debug(f"Dropping existing upmap {pgid}: ({from_osd} -> {to_osd})")
    for osd_id in cluster_state['osds']:
        if is_past_backfillfull(cluster_state, osd_id):
            logger.warning(f"osd.{osd_id} is still projected past backfillfull_ratio after rebuilding upmaps")

def queue_upmap_mapping_addition(cluster_state, pgid, mapping, logger):
    logger.debug(f"Queueing upmap mapping addition for {pgid}: Adding {mapping} to {cluster_state['pgs'][pgid]['upmaps']}")

    from_osd, to_osd = mapping
    pool_id = int(pgid.split('.')[0])
    pool = cluster_state['pools'][pool_id]
    num_bytes = cluster_state['pgs'][pgid]['num_bytes']
    # Each EC shard only holds num_bytes / k; replica shards hold the full PG
    per_osd_bytes = num_bytes if pool['type'] == 'replica' else num_bytes / pool['k']

    upmaps = cluster_state['pgs'][pgid]['upmaps']
    old_items = list(upmaps)
    upmaps[:] = items_after_addition(upmaps, mapping)
    update_upmap_roles(cluster_state, pgid, old_items, upmaps)

    # Reflect the new placement in the up set so subsequent iterations see it
    up = cluster_state['pgs'][pgid]['up']
    for i, osd in enumerate(up):
        if osd == from_osd:
            up[i] = to_osd
            break

    cluster_state['osds'][from_osd]['future_usage'] -= per_osd_bytes
    cluster_state['osds'][from_osd]['future_pgs'] -= 1
    cluster_state['osds'][from_osd]['future_pgs_by_pool'][pool_id] = \
        cluster_state['osds'][from_osd]['future_pgs_by_pool'].get(pool_id, 0) - 1
    cluster_state['osds'][to_osd]['future_usage'] += per_osd_bytes
    cluster_state['osds'][to_osd]['future_pgs'] += 1
    cluster_state['osds'][to_osd]['future_pgs_by_pool'][pool_id] = \
        cluster_state['osds'][to_osd]['future_pgs_by_pool'].get(pool_id, 0) + 1
    cluster_state['upmap_queue'][pgid] = cluster_state['pgs'][pgid]['upmaps']

# Byte balancing (see balance_off_target_osds): only move a shard between two
# OSDs that are both within their PG-count range if their projected
# utilization differs by at least this much, and the shard is at least this
# big a share of the receiving OSD's size. Smaller differences aren't worth a
# shard of backfill each.
BYTE_BALANCE_MIN_GAP = 0.01
BYTE_BALANCE_MIN_SHARD = 0.001

def pool_shard_bytes(cluster_state):
    """{pool_id: average bytes per shard}, the granularity a pool balances bytes at."""
    total = defaultdict(int)
    for pgid, pg in cluster_state['pgs'].items():
        total[int(pgid.split('.')[0])] += pg['num_bytes']
    sizes = {}
    for pool_id, pool in cluster_state['pools'].items():
        per_shard = pool.get('k', 1) if pool['type'] == 'erasure' else 1
        sizes[pool_id] = total[pool_id] / max(pool['pgs'], 1) / per_shard
    return sizes

def balance_off_target_osds(cluster_state, logger):
    """Queue new upmaps so every OSD's PG count is within its per-pool range,
    then use the slack in those ranges to even out bytes.

    Pools go largest shards first. Each pool's range is only floor..floor+1
    PGs per OSD, and which OSDs end up with the extra one is free to choose:
    give it to the OSDs that are emptiest in bytes so far (projected
    utilization), so the smaller pools fill in around the larger ones. Ties in
    the count pass are broken that way; then a byte pass moves shards from
    fuller to emptier OSDs while both stay within their range (see
    BYTE_BALANCE_MIN_GAP).
    """
    logger.debug("Adding upmap mappings to pull off-target OSDs into their per-pool range")

    osds = cluster_state['osds']
    shard_sizes = pool_shard_bytes(cluster_state)

    def count(osd_id, pool_id):
        return osds[osd_id]['future_pgs_by_pool'].get(pool_id, 0)

    def target(osd_id, pool_id):
        return osds[osd_id]['target_pgs_by_pool'].get(pool_id, (0, 0))

    def utilization(osd_id):
        size = osds[osd_id].get('size')
        return projected_usage(cluster_state, osd_id) / size if size else None

    for pool_id, pool in sorted(cluster_state['pools'].items(), key=lambda p: (-shard_sizes[p[0]], p[0])):
        rule = cluster_state['crush_rules'][pool['crush_rule']]
        failure_domain = get_rule_failure_domain(rule)
        valid_osds = set(rule['valid_osds'])
        bucket_map = cluster_state['osd_bucket_maps'].get(failure_domain, {})
        pool_pgs = [(pgid, pg) for pgid, pg in cluster_state['pgs'].items()
                    if pgid.startswith(f"{pool_id}.")]
        # Set by rebuild_upmaps(): where each PG's shards are before this run
        prefer_free = any('original_up' in pg for _, pg in pool_pgs)
        is_replica = pool['type'] == 'replica'

        # osd -> indices into pool_pgs of the PGs it's in, so a donor only
        # looks at its own PGs (in pool order, which keeps results stable)
        def index_pgs():
            index = defaultdict(set)
            for i, (_, pg) in enumerate(pool_pgs):
                for osd_id in pg['up']:
                    index[osd_id].add(i)
            return index
        osd_pgs = index_pgs()

        def free_targets(pg, from_osd):
            """OSDs that already hold the data from_osd would hand over: moving
            there costs no data movement. Replicas are interchangeable; an EC
            shard is only already there if the OSD held that same shard
            position before this run."""
            original_up = pg.get('original_up', ())
            if is_replica:
                return original_up
            pos = pg['up'].index(from_osd)
            return (original_up[pos],) if pos < len(original_up) else ()

        def move_one(from_osd, dests, relayed=False, accept=None):
            """Move one of from_osd's PGs to the first valid OSD in dests (best
            first). accept(pgid, to_osd), if given, must also agree. Returns
            whether a move was queued."""
            dest_rank = {osd_id: i for i, osd_id in enumerate(dests)}
            # Recipients grouped by failure domain: when a PG already
            # spans most domains (e.g. 11 EC shards over 12 racks), only
            # the few recipients in its free domains need checking.
            dests_by_bucket = defaultdict(list)
            for osd_id in dests:
                dests_by_bucket[bucket_map.get(osd_id)].append(osd_id)
            donor_pgs = sorted(osd_pgs[from_osd])
            # Cheap pre-checks for would_mix_roles(), which rejects most
            # candidates on clusters with many upmaps. Without a chain to
            # collapse, a move off an OSD that already receives in this
            # pool, or onto one that already gives, always mixes roles.
            roles = get_upmap_roles(cluster_state)
            donor_receives = roles.get((pool_id, from_osd), (0, 0))[0] > 0

            def gives_in_pool(osd_id):
                return roles.get((pool_id, osd_id), (0, 0))[1] > 0

            # Moves that cost no data movement first, then any valid move
            for free_only in ((True, False) if prefer_free else (False,)):
                for i in donor_pgs:
                    pgid, pg = pool_pgs[i]
                    if from_osd not in pg['up']:
                        continue
                    # The item (if any) that redirected this PG onto from_osd:
                    # moving on from there collapses the chain
                    chained_from = next((f for f, t in pg['upmaps'] if t == from_osd), None)
                    if not relayed and donor_receives and chained_from is None:
                        continue
                    peer_buckets = {
                        bucket_map.get(o) for o in pg['up']
                        if o != from_osd and o != CRUSH_ITEM_NONE
                    }
                    if free_only:
                        candidates = sorted((o for o in free_targets(pg, from_osd) if o in dest_rank),
                                            key=dest_rank.get)
                    else:
                        allowed = [dests_by_bucket[b] for b in dests_by_bucket if b not in peer_buckets]
                        if sum(len(group) for group in allowed) * 4 < len(dests):
                            candidates = sorted((o for group in allowed for o in group), key=dest_rank.get)
                        else:
                            candidates = dests
                    for to_osd in candidates:
                        if to_osd in pg['up']:
                            continue
                        if bucket_map.get(to_osd) in peer_buckets:
                            continue
                        if not relayed and to_osd != chained_from and gives_in_pool(to_osd):
                            continue
                        if not fits_below_backfillfull(cluster_state, to_osd, pgid):
                            continue
                        if accept is not None and not accept(pgid, to_osd):
                            continue
                        if not relayed and would_mix_roles(cluster_state, pgid, (from_osd, to_osd)):
                            continue
                        logger.info(
                            f"Adding balancing upmap {pgid}: ({from_osd} -> {to_osd}) "
                            f"[pool={pool_id}]"
                        )
                        queue_upmap_mapping_addition(cluster_state, pgid, (from_osd, to_osd), logger)
                        osd_pgs[from_osd].discard(i)
                        osd_pgs[to_osd].add(i)
                        return True
            return False

        while True:
            utils = {o: utilization(o) for o in valid_osds}
            # Donors: OSDs whose count is strictly above their floor, so
            # donating one PG keeps them within range. Over-ceil OSDs sort
            # first (largest excess above floor), then the fullest in bytes.
            donors = []
            for osd_id in valid_osds:
                floor = target(osd_id, pool_id)[0]
                if count(osd_id, pool_id) > floor:
                    u = utils[osd_id]
                    donors.append((floor - count(osd_id, pool_id), -u if u is not None else 0, osd_id))
            if not donors:
                break
            donors.sort()

            # Recipients: OSDs whose count is strictly below their ceil, so
            # receiving one PG keeps them within range. Under-floor OSDs (the
            # largest room below ceil) sort first, then the emptiest in bytes:
            # that's who gets this pool's extra PGs.
            recipients = []
            for osd_id in valid_osds:
                ceil = target(osd_id, pool_id)[1]
                if count(osd_id, pool_id) < ceil:
                    u = utils[osd_id]
                    recipients.append((count(osd_id, pool_id) - ceil, u if u is not None else 2.0, osd_id))
            recipients.sort()
            destinations = [osd_id for _, _, osd_id in recipients]
            under_floor = [o for o in destinations if count(o, pool_id) < target(o, pool_id)[0]]

            made_move = False
            for _, _, from_osd in donors:
                donor_is_over = count(from_osd, pool_id) > target(from_osd, pool_id)[1]
                # Only commit a move that actually fixes an imbalance. If the
                # donor isn't over-ceil, the recipient must be under-floor;
                # otherwise both endpoints are already in range and moving a
                # PG between them is left to the byte pass below.
                dests = destinations if donor_is_over else under_floor
                if not dests:
                    continue
                # An OSD that drain_to_at_ceil_osd() relayed a PG through may
                # pass a PG on while over its ceil, even though it now has
                # upmaps both onto and off it — that second hop is what
                # finishes the drain.
                relayed = donor_is_over and (pool_id, from_osd) in cluster_state.get('drain_relays', ())
                if move_one(from_osd, dests, relayed):
                    made_move = True
                    break

            if not made_move:
                made_move = drain_to_at_ceil_osd(cluster_state, pool_id, valid_osds, bucket_map, logger)
                if made_move:
                    osd_pgs = index_pgs()

            if not made_move:
                break

        balance_pool_bytes(cluster_state, pool_id, valid_osds, count, target, utilization, move_one)

def balance_pool_bytes(cluster_state, pool_id, valid_osds, count, target, utilization, move_one):
    """Byte pass for one pool whose PG counts are in range: move shards from
    the fullest OSDs (above floor) to the emptiest (below ceil), keeping both
    within range. A move needs the two OSDs' projected utilization to differ by
    at least BYTE_BALANCE_MIN_GAP, a shard of at least BYTE_BALANCE_MIN_SHARD
    of the receiver's size, and must not leave the receiver fuller than the
    donor, so every move narrows the spread and the pass can't oscillate."""
    osds = cluster_state['osds']

    def accept_from(from_osd):
        def accept(pgid, to_osd):
            moving = shard_bytes(cluster_state, pgid)
            from_size, to_size = osds[from_osd]['size'], osds[to_osd]['size']
            if moving < BYTE_BALANCE_MIN_SHARD * to_size:
                return False
            return ((projected_usage(cluster_state, from_osd) - moving) / from_size
                    >= (projected_usage(cluster_state, to_osd) + moving) / to_size)
        return accept

    while True:
        utils = {o: u for o in valid_osds if (u := utilization(o)) is not None and target(o, pool_id)[1] > 0}
        donors = sorted((o for o in utils if count(o, pool_id) > target(o, pool_id)[0]),
                        key=lambda o: (-utils[o], o))
        recipients = sorted((o for o in utils if count(o, pool_id) < target(o, pool_id)[1]),
                            key=lambda o: (utils[o], o))
        moved = False
        for from_osd in donors:
            dests = [o for o in recipients if utils[from_osd] - utils[o] >= BYTE_BALANCE_MIN_GAP]
            if not dests:
                break       # donors are fullest first: the rest are even closer
            if move_one(from_osd, dests, accept=accept_from(from_osd)):
                moved = True
                break
        if not moved:
            return

def drain_to_at_ceil_osd(cluster_state, pool_id, valid_osds, bucket_map, logger):
    """Move one PG off an OSD whose target is 0 when no in-range move exists.

    A ceil of 0 means the OSD is being drained (out, or CRUSH weight ~0). Its
    last PGs can get stuck when every OSD with room below its ceil is already
    in the PG or shares a failure domain with it. In that case, let the PG go
    to an OSD that's already at (or over) its ceil, least excess first. That
    OSD is then over-ceil, so the next pass of balance_off_target_osds()
    treats it as a donor and passes some other PG on to an OSD with room.

    This can't loop: it only ever moves PGs off ceil-0 OSDs, and normal moves
    never move PGs onto them (their count is never below a ceil of 0).

    It deliberately ignores would_mix_roles(): the at-ceil OSD ends up with
    upmaps moving data both onto and off it, but emptying a drained OSD wins.
    The OSD is recorded in cluster_state['drain_relays'] so its follow-up move
    is exempt too.
    """
    osds = cluster_state['osds']

    def target(osd_id):
        return osds[osd_id]['target_pgs_by_pool'].get(pool_id, (0, 0))

    def count(osd_id):
        return osds[osd_id]['future_pgs_by_pool'].get(pool_id, 0)

    draining = sorted((o for o in valid_osds if target(o)[1] == 0 and count(o) > 0),
                      key=lambda o: (-count(o), o))
    destinations = sorted((o for o in valid_osds if target(o)[1] > 0),
                          key=lambda o: (count(o) - target(o)[1], o))

    for from_osd in draining:
        for pgid, pg in cluster_state['pgs'].items():
            if not pgid.startswith(f"{pool_id}."):
                continue
            if from_osd not in pg['up']:
                continue
            peer_buckets = {
                bucket_map.get(o) for o in pg['up']
                if o != from_osd and o != CRUSH_ITEM_NONE
            }
            for to_osd in destinations:
                if to_osd in pg['up']:
                    continue
                if bucket_map.get(to_osd) in peer_buckets:
                    continue
                if not fits_below_backfillfull(cluster_state, to_osd, pgid):
                    continue
                logger.info(
                    f"Adding draining upmap {pgid}: ({from_osd} -> {to_osd}) "
                    f"[pool={pool_id}, to_count={count(to_osd)}/ceil={target(to_osd)[1]}]"
                )
                queue_upmap_mapping_addition(cluster_state, pgid, (from_osd, to_osd), logger)
                cluster_state.setdefault('drain_relays', set()).add((pool_id, to_osd))
                return True

    return False

def apply_upmap_items(raw, items, is_in):
    """The up set Ceph computes from CRUSH's raw set and a PG's pg_upmap_items.

    Mirrors OSDMap::_apply_upmap: items apply in order, and (from, to) replaces
    from only if from is in the set, to isn't, and to isn't marked out.
    """
    up = list(raw)
    for from_osd, to_osd in items:
        if to_osd in up:
            continue
        if to_osd != CRUSH_ITEM_NONE and not is_in(to_osd):
            continue
        if from_osd in up:
            up[up.index(from_osd)] = to_osd
    return up

def unapply_upmap_items(up, items, is_in):
    """CRUSH's raw set for a PG: undo its items last-first, skipping ones Ceph didn't apply."""
    raw = list(up)
    for from_osd, to_osd in reversed(items):
        if to_osd in raw and from_osd not in raw and is_in(to_osd):
            raw[raw.index(to_osd)] = from_osd
    return raw

def items_for_up(raw, up, is_in):
    """Minimal pg_upmap_items that turn CRUSH's raw set into up, or None.

    One (raw[i], up[i]) item per position that differs. An item only applies
    if its target isn't in the set yet, so an item whose target is another
    position's raw OSD has to come after the item moving that OSD out. A swap
    can't be expressed at all (Ceph doesn't allow bidirectional items).
    A position with no OSD (NONE: e.g. its OSD is down) can stay empty, but
    nothing can be mapped from it.
    """
    if len(raw) != len(up) or any(r == CRUSH_ITEM_NONE and u != CRUSH_ITEM_NONE for r, u in zip(raw, up)):
        return None
    pending = {i: (raw[i], up[i]) for i in range(len(raw)) if raw[i] != up[i]}
    current = list(raw)
    items = []
    while pending:
        ready = [i for i, (_, to_osd) in pending.items() if to_osd not in current]
        if not ready:
            return None
        i = min(ready)
        from_osd, to_osd = pending.pop(i)
        items.append((from_osd, to_osd))
        current[i] = to_osd
    if apply_upmap_items(raw, items, is_in) != list(up):
        return None
    return items

def failure_domain_conflicts(up, bucket_of):
    """How many OSDs in up share a failure domain with an earlier one."""
    buckets = [bucket_of(o) for o in up if o != CRUSH_ITEM_NONE]
    buckets = [b for b in buckets if b is not None]
    return len(buckets) - len(set(buckets))

def next_upmap_step(raw, current_up, target_up, is_in, utilization=None, bucket_of=None, spares=None,
                    spare_rank=None, can_start=None):
    """pg_upmap_items for the smallest step toward target_up, or None.

    Normally that moves exactly one shard, off the fullest OSD first (per
    utilization, {osd: used fraction}), but first of all to an OSD where
    can_start(osd) says the backfill can start right away. Every intermediate up set must keep
    the PG's failure domains distinct (bucket_of: osd -> bucket): if it doesn't,
    the mon's upmap check (OSDMap::check_pg_upmaps -> verify_upmap) cancels
    every upmap item of the PG, not just the new one.

    No single-shard step is valid when shards have to trade failure domains:
    shard 1 moves into the domain shard 2 is leaving, shard 2 into the one
    shard 3 is leaving, ... back to shard 1. Then one shard of that cycle hops
    to a temporary OSD in a failure domain the PG neither uses nor wants
    (spares: {bucket: [osd, ...]}, best first per spare_rank), which frees its
    domain; the rest of the cycle can then move one shard at a time, and the
    hopping shard moves on to its target last. That costs one extra shard move
    but never moves several shards of a PG at once. Without a usable spare,
    change the fewest shards together that is valid.
    """
    if not (len(raw) == len(current_up) == len(target_up)):
        return None
    utilization = utilization or {}
    allowed = failure_domain_conflicts(target_up, bucket_of) if bucket_of else 0
    differing = sorted((i for i in range(len(current_up)) if current_up[i] != target_up[i]),
                       key=lambda i: (can_start is not None and not can_start(target_up[i]),
                                      -utilization.get(current_up[i], 0), i))

    def items_if_valid(step_up):
        if len(set(step_up)) != len(step_up):
            return None     # a target OSD is still in another slot that isn't changing yet
        if bucket_of and failure_domain_conflicts(step_up, bucket_of) > allowed:
            return None
        return items_for_up(raw, step_up, is_in)

    def toward(up, positions):
        step_up = list(up)
        for i in positions:
            step_up[i] = target_up[i]
        return step_up

    for i in differing:
        items = items_if_valid(toward(current_up, (i,)))
        if items is not None:
            return items

    if spares:
        items = hop_step(current_up, target_up, differing, spares, spare_rank, bucket_of,
                         items_if_valid, toward)
        if items is not None:
            return items

    for size in range(2, len(differing) + 1):
        for combo in itertools.combinations(differing, size):
            items = items_if_valid(toward(current_up, combo))
            if items is not None:
                return items
    return None

def hop_step(current_up, target_up, differing, spares, spare_rank, bucket_of, items_if_valid, toward):
    """Items moving one shard to a temporary OSD so the rest of the PG can step
    one shard at a time, or None. See next_upmap_step()."""
    def domain(osd_id):
        return bucket_of(osd_id) if bucket_of else osd_id
    used = {domain(o) for o in list(current_up) + list(target_up) if o != CRUSH_ITEM_NONE}
    free = [o for d, group in spares.items() if d is not None and d not in used for o in group]
    if not free:
        return None
    free.sort(key=spare_rank)
    for i in differing:
        if current_up[i] == CRUSH_ITEM_NONE:
            continue
        freed = domain(current_up[i])
        # only worth it if another shard is waiting for this shard's domain
        if not any(domain(target_up[j]) == freed for j in differing if j != i):
            continue
        for spare in free:
            hop_up = list(current_up)
            hop_up[i] = spare
            items = items_if_valid(hop_up)
            if items is None:
                continue
            # the hop must let some shard reach its target on its own next
            if any(items_if_valid(toward(hop_up, (j,))) is not None for j in differing if j != i):
                return items
            break   # which domain is freed decides that, not which spare; try another shard
    return None

def is_pg_settled(pg):
    """active+clean, nothing left to backfill: safe to start the PG's next change."""
    state = set(pg['state'])
    return {'active', 'clean'} <= state and 'remapped' not in state and pg['up'] == pg['acting']

def get_osd_dump(cluster):
    return mon_json(cluster, 'osd dump')

# Releases whose OSDs default to the wpq op queue; quincy and later default to mclock_scheduler
PRE_QUINCY = PRE_LUMINOUS | {'luminous', 'mimic', 'nautilus', 'octopus', 'pacific'}

DEFAULT_MAX_BACKFILLS = 1

def osd_config_value(config_dump, osd_id, osd, name):
    """An option's value for one OSD from 'config dump', or None if it isn't set there.

    Like the mons' ConfigMap: an osd.N entry beats an osd one, which beats a
    global one, and within a section an entry whose mask (CRUSH location like
    host:foo, or class:hdd) matches the OSD beats a less specific one. Entries
    whose mask doesn't match the OSD don't apply to it.
    """
    sections = {'global': 0, 'osd': 1, f'osd.{osd_id}': 2}
    location = osd.get('crush_location', {})
    best, best_rank = None, None
    for entry in config_dump:
        if entry.get('name') != name or entry.get('section') not in sections:
            continue
        parts = [p.partition(':') for p in entry.get('mask', '').split('/') if p]
        if not all((osd.get('device_class') if kind == 'class' else location.get(kind)) == value
                   for kind, _, value in parts):
            continue
        rank = (sections[entry['section']], len(parts))
        if best_rank is None or rank >= best_rank:
            best, best_rank = entry.get('value'), rank
    return best

def backfill_limits(config_dump, osds, release):
    """{osd: how many backfills it takes part in at once} from 'config dump'.

    Each OSD grants osd_max_backfills reservations as a PG's primary, and as
    many again as a backfill target. Under the mclock scheduler (the default
    osd_op_queue from quincy on) the OSD holds it at 1 unless
    osd_mclock_override_recovery_settings is true. release is the osd map's
    require_osd_release, which decides the default scheduler.
    """
    limits = {}
    for osd_id, osd in osds.items():
        def value(name):
            return osd_config_value(config_dump, osd_id, osd, name)
        queue = value('osd_op_queue') or ('wpq' if release in PRE_QUINCY else 'mclock_scheduler')
        override = (value('osd_mclock_override_recovery_settings') or '').lower() in ('true', '1', 'yes')
        if queue == 'mclock_scheduler' and not override:
            limits[osd_id] = DEFAULT_MAX_BACKFILLS
            continue
        try:
            limits[osd_id] = max(0, int(value('osd_max_backfills') or DEFAULT_MAX_BACKFILLS))
        except ValueError:
            limits[osd_id] = DEFAULT_MAX_BACKFILLS
    return limits

def get_backfill_limits(cluster, osd_dump, osds, override=None):
    """{osd: backfill limit}: override for every OSD if given (--max-backfills),
    else read from the cluster's configuration (see backfill_limits())."""
    if override is not None:
        return {osd_id: override for osd_id in osds}
    return backfill_limits(mon_json(cluster, 'config dump'), osds, osd_dump.get('require_osd_release', ''))

def describe_backfill_limits(limits):
    """'3 on 10 OSDs, 1 on 2 OSDs'"""
    counts = Counter(limits.values())
    return ', '.join(f"{n} on {c} OSD{'s' if c != 1 else ''}" for n, c in sorted(counts.items(), reverse=True))

def pg_primary(pg):
    """The PG's acting primary: where its backfill runs from."""
    primary = pg.get('acting_primary')
    if primary is not None and primary >= 0:
        return primary
    return next((o for o in pg['acting'] if o != CRUSH_ITEM_NONE), None)

def backfill_reservations(pgs, erasure_pools=()):
    """(local, remote): Counters of the backfill and recovery reservations each
    OSD holds or has queued, as a PG's primary (local) and as one of its
    targets (remote).

    A PG that's backfilling, waiting to, or remapped and still peering counts
    on its primary and on each OSD it backfills onto; one that's recovering,
    or waiting to, counts on its primary and every other OSD in it. Toofull
    PGs hold nothing while they wait to retry. A replicated PG backfills onto
    the OSDs in its up set but not its acting set. An EC PG (erasure_pools:
    pool ids) backfills shard by shard, onto every OSD whose position differs
    between the two, even one in both (shards that swap OSDs, as
    upmap-remapped leaves behind).
    """
    local, remote = Counter(), Counter()
    for pgid, pg in pgs.items():
        state = set(pg['state'])
        if state & {'backfill_toofull', 'recovery_toofull'}:
            continue
        backfill = bool(state & {'backfilling', 'backfill_wait'}) or (
            pg['up'] != pg['acting'] and 'clean' not in state)
        recovery = bool(state & {'recovering', 'recovery_wait'})
        if not (backfill or recovery):
            continue
        primary = pg_primary(pg)
        if primary is None:
            continue
        local[primary] += 1
        if recovery:
            targets = (set(pg['up']) | set(pg['acting'])) - {primary}
        elif int(pgid.split('.')[0]) in erasure_pools:
            targets = {u for u, a in zip(pg['up'], pg['acting']) if u != a}
        else:
            targets = set(pg['up']) - set(pg['acting'])
        for osd_id in targets - {CRUSH_ITEM_NONE}:
            remote[osd_id] += 1
    return local, remote

def plan_fingerprint(osd_dump):
    """Everything the plan depends on except upmaps, which coral itself changes."""
    return (
        osd_dump.get('crush_version'),
        tuple(sorted((o['osd'], o['up'], o['in'], o['weight']) for o in osd_dump['osds'])),
        # pg_placement_num is pgp_num: during a PG split it changes on its own
        # schedule and moves child PGs to new OSDs
        tuple(sorted((p['pool'], p['pg_num'], p.get('pg_placement_num'), p['size'], p['crush_rule'])
                     for p in osd_dump['pools'])),
    )

def align_replicas(current_up, target_up):
    """Reorder a replicated PG's target so OSDs it keeps stay in their current
    slots and arriving OSDs take the slots of leaving ones.

    Replicas are interchangeable, so only membership costs data movement.
    Stepping works slot by slot; without this, an OSD that stays in the PG but
    changes slot would have its copy moved off and then back on.
    """
    if len(current_up) != len(target_up):
        return list(target_up)
    arriving = [o for o in target_up if o not in current_up]
    return [o if o in target_up else arriving.pop(0) for o in current_up]

def build_upmap_plan(cluster_state):
    """{pgid: target up set} for every PG whose upmap items the rebuild and balancing changed."""
    plan = {}
    osds = cluster_state['osds']
    def is_in(osd_id):
        return osds.get(osd_id, {}).get('in', 1) != 0
    for pgid, pg in cluster_state['pgs'].items():
        original_items = pg.get('original_upmaps', pg['upmaps'])
        original_up = pg.get('original_up', pg['up'])
        if pg['up'] == original_up and sorted(pg['upmaps']) == sorted(original_items):
            continue
        target_up = list(pg['up'])
        if cluster_state['pools'][int(pgid.split('.')[0])]['type'] == 'replica':
            aligned = align_replicas(original_up, target_up)
            raw = unapply_upmap_items(original_up, original_items, is_in)
            if items_for_up(raw, aligned, is_in) is not None:
                target_up = aligned
        plan[pgid] = target_up
    return plan

def pool_failure_domains(cluster_state):
    """{pool_id: {osd: bucket}} for each pool's CRUSH rule failure domain."""
    domains = {}
    for pool_id, pool in cluster_state['pools'].items():
        rule = cluster_state['crush_rules'][pool['crush_rule']]
        domains[pool_id] = cluster_state['osd_bucket_maps'].get(get_rule_failure_domain(rule), {})
    return domains

def pool_rule_osds(cluster_state):
    """{pool_id: OSDs the pool's CRUSH rule can place shards on}."""
    return {pool_id: cluster_state['crush_rules'][pool['crush_rule']]['valid_osds']
            for pool_id, pool in cluster_state['pools'].items()}

class UpmapPlan(dict):
    """{pgid: target up set}, plus balance: {pgid: target up set} for the PGs
    the balance plan changes, the placement they reach first (see
    plan_upmaps()). apply_upmap_round() treats a plain dict as all balancing."""

    def __init__(self, plan=(), balance=None):
        super().__init__(plan)
        self.balance = dict(balance or {})
        self.balanced = set()   # PGs that have reached their balance target: they head for the plan's now

def start_from_current(cluster_state):
    """Plan from where the data is now: keep every upmap item, and count only
    the items the plan changes in would_mix_roles(). Items already in place
    move no data, so they don't make an OSD one data moves onto or off."""
    for pg in cluster_state['pgs'].values():
        pg['original_upmaps'] = list(pg['upmaps'])
        pg['original_up'] = list(pg['up'])
    cluster_state['upmap_roles'] = defaultdict(lambda: [0, 0])

def plan_upmaps(cluster_state, logger):
    """Compute target placements. Returns (UpmapPlan, fingerprint of the OSD
    map cluster_state was read from).

    Two plans. The balance plan starts from where the data is now
    (start_from_current()) and moves only what it takes to bring every OSD
    into its range. The full plan starts from CRUSH's placement
    (rebuild_upmaps()), dropping the existing upmap items that don't help, so
    the cluster ends up with as few upmaps as balancing allows. Each PG steps
    to its balance target first and then on to its full target; the moves
    that only the full plan makes are cleanup. A PG the balance plan moves but
    the full plan doesn't goes back where it was.
    """
    fingerprint = cluster_state['fingerprint']

    balance_state = copy.deepcopy(cluster_state)
    start_from_current(balance_state)
    balance_off_target_osds(balance_state, logger)
    balance = build_upmap_plan(balance_state)

    # Simulate removing every upmap, then keep only the existing ones that help
    rebuild_upmaps(cluster_state, logger)

    # Add new upmap mappings to pull off-target OSDs into their per-pool range
    balance_off_target_osds(cluster_state, logger)
    plan = build_upmap_plan(cluster_state)
    for pgid in balance:
        if pgid not in plan:
            plan[pgid] = list(cluster_state['pgs'][pgid]['up'])
    logger.info(f"Balance plan: {len(balance)} PG(s) to move first; full plan: {len(plan)} PG(s)")
    return UpmapPlan(plan, balance), fingerprint

def send_upmap_items(cluster, pgid, items, is_dryrun, logger):
    """Set a PG's pg_upmap_items (or remove them all). Returns False if the mon refused."""
    if items:
        ids = [osd for pair in items for osd in pair]
        cmd = {'prefix': 'osd pg-upmap-items', 'pgid': pgid, 'id': ids, 'format': 'json'}
        text = f"ceph osd pg-upmap-items {pgid} {' '.join(str(i) for i in ids)}"
    else:
        cmd = {'prefix': 'osd rm-pg-upmap-items', 'pgid': pgid, 'format': 'json'}
        text = f"ceph osd rm-pg-upmap-items {pgid}"
    if is_dryrun:
        print(text)
        return True
    logger.info(f"Setting upmap items for {pgid}: {items}")
    ret, output, errs = cluster.mon_command(json.dumps(cmd), b'', timeout=5)
    if ret != 0:
        logger.error(f"'{text}' failed ({ret}): {errs}")
        return False
    return True

# pg-upmap-items commands in flight at once. Each one waits for the mon to
# commit an osdmap proposal; sent together, the mon commits them in the same
# epochs instead of one epoch per command (5 is pgremapper's default).
SEND_CONCURRENCY = 5

def send_upmap_batch(cluster, changes, is_dryrun, logger):
    """Send {pgid: items} with send_upmap_items(), up to SEND_CONCURRENCY at a
    time. Returns the set of pgids the mon accepted. A dry run prints the
    commands in order."""
    if is_dryrun or SEND_CONCURRENCY <= 1 or len(changes) <= 1:
        return {pgid for pgid, items in changes.items()
                if send_upmap_items(cluster, pgid, items, is_dryrun, logger)}
    started = time.monotonic()
    with concurrent.futures.ThreadPoolExecutor(max_workers=SEND_CONCURRENCY) as pool:
        results = list(pool.map(lambda change: send_upmap_items(cluster, *change, False, logger),
                                changes.items()))
    accepted = {pgid for pgid, ok in zip(changes, results) if ok}
    logger.info(f"Sent {len(accepted)} upmap change(s) in {time.monotonic() - started:.1f}s")
    return accepted

def apply_upmap_round(cluster, plan, pgs, is_in, is_dryrun, logger, utilization=None, nearfull_ratio=None,
                      failure_domains=None, spare_osds=None, max_backfills=None, osd_sizes=None,
                      shard_divisor=None, fill_limit=None, erasure_pools=()):
    """Start the next single-shard change on every settled PG not yet at its target
    whose backfill can start right away.

    All of a PG's backfill flows through its primary, and the PG holds a backfill
    reservation on the primary and every target OSD until the whole PG is done.
    Moving one shard per PG at a time spreads that load across many primaries
    and frees each reservation as soon as its shard lands.

    Data comes off full OSDs first. A PG is urgent if its plan moves a shard
    off an OSD at or above nearfull_ratio. While any urgent PG can step this
    round or is busy backfilling toward it, only urgent PGs start (fullest
    first); the rest wait for a later round. An urgent PG that's stuck
    (toofull, peering, degraded, ...) doesn't hold the others back. Steps
    that move no data (dropping items that no longer do anything) always go.

    utilization is {osd: used fraction}; failure_domains is {pool_id: {osd:
    bucket}} for the pool rule's failure domain, used to keep every
    intermediate step valid. spare_osds is {pool_id: [osd, ...]}, the up and
    in OSDs the pool's rule can use: when shards have to trade failure domains,
    one hops to the least loaded of these first (see next_upmap_step()).

    max_backfills is {osd: backfill limit} (see backfill_limits()). With it, a
    step that moves data starts only if its PG's primary and the OSD it moves
    to both have a free backfill reservation, counting the ones that running
    and queued backfill and recovery hold (backfill_reservations()) and the
    ones this round's steps take. A PG that would only queue (backfill_wait)
    waits instead, so its upmap items stay unchanged until it can move: then
    the misplaced data is all moving, and a later plan can still change its
    mind for free. Each PG prefers a step it can start (and a temporary home
    with a free slot). Without max_backfills, every settled PG steps.
    With osd_sizes ({osd: bytes}) and shard_divisor ({pool_id: k for EC, 1
    for replicas}), a step that moves data only starts if every OSD it moves
    to stays within fill_limit (default nearfull_ratio) of its size, counting
    what it holds now and everything already on its way to it (fill_gate()),
    or within what it'll hold once the whole plan is done, if that's more.
    Steps moving data off an OSD that's held back like that go first, so it
    makes room for what it's waiting for. If nothing is moving at all and
    only held-back steps are left, the one that overshoots least starts.

    Balancing goes first. With an UpmapPlan, each PG steps to its balance
    target before its plan target; the steps after that are cleanup, and a
    cleanup step doesn't start while its primary or an OSD it moves data to
    still has balancing to do.

    Otherwise the steps for the OSDs furthest from their goal (FillGate.goal:
    their fill once every PG is at its plan target) get the free backfill
    slots first, then those off the fullest OSDs, and each PG moves its shard
    off its fullest OSD first. Fills count the backfills already moving data
    onto and off each OSD (FillGate.fill()), re-checked as the round's steps
    are taken, so the next furthest OSD's moves start once the furthest
    one's in-flight moves bring it level. Without osd_sizes there's no goal:
    the fullest OSDs' moves go first.
    Returns (changes started, PGs not yet at their target).
    """
    utilization = utilization or {}
    failure_domains = failure_domains or {}
    spare_osds = spare_osds or {}
    hops = defaultdict(int)     # temporary homes picked this round, to spread them out
    spares_by_pool = {}
    if max_backfills is not None:
        local, remote = backfill_reservations(pgs, erasure_pools)
    gate = None
    if osd_sizes is not None and shard_divisor is not None:
        gate = FillGate(plan, pgs, utilization, osd_sizes, shard_divisor,
                        fill_limit if fill_limit is not None else nearfull_ratio)

    def fill(osd_id):
        """How full osd_id is, counting the backfills onto and off it if its size is known."""
        projected = gate.fill(osd_id) if gate is not None else None
        return projected if projected is not None else utilization.get(osd_id, 0)
    # as of the start of the round, for picking each PG's step
    start_fill = {o: fill(o) for o in set(utilization) | set(osd_sizes or ())}

    def limit(osd_id):
        return max_backfills.get(osd_id, DEFAULT_MAX_BACKFILLS)

    def can_start(osd_id):
        """Whether osd_id can take another backfill as a target now."""
        return max_backfills is None or remote[osd_id] < limit(osd_id)

    def spares_for(pool_id, bucket_map):
        """{bucket: [osd, ...]} of the pool's spare OSDs that aren't nearfull."""
        if pool_id not in spares_by_pool:
            groups = defaultdict(list)
            for osd_id in spare_osds.get(pool_id, ()):
                if not is_nearfull(osd_id):
                    groups[bucket_map.get(osd_id) if bucket_map is not None else osd_id].append(osd_id)
            spares_by_pool[pool_id] = groups
        return spares_by_pool[pool_id]

    def spare_rank(osd_id):
        return not can_start(osd_id), hops[osd_id], start_fill.get(osd_id, 0), osd_id

    def is_nearfull(osd_id):
        return nearfull_ratio is not None and utilization.get(osd_id, 0) >= nearfull_ratio

    def is_progressing(pg):
        state = set(pg['state'])
        return (bool(state & {'backfilling', 'backfill_wait', 'recovering', 'recovery_wait'})
                and not state & {'backfill_toofull', 'recovery_toofull'})

    # Balancing first: each PG steps to its balance target before the rest of
    # its plan target (cleanup), and a cleanup step doesn't start on an OSD
    # that still has balancing to do: its primary, the OSDs it moves data
    # off, and the ones it's headed to (or still backfilling onto).
    # A PG that has landed on its balance target goes on to its plan target
    # (plan.balanced remembers it across rounds, so it doesn't head back).
    balance = getattr(plan, 'balance', None)
    balanced = getattr(plan, 'balanced', set())
    busy = set()
    for pgid, balance_up in (balance or {}).items():
        pg = pgs.get(pgid)
        if pg is None or pgid in balanced:
            continue
        if pg['up'] == balance_up == pg['acting']:
            balanced.add(pgid)
            continue
        busy.add(pg_primary(pg))
        for current in (pg['up'], pg['acting']):
            busy |= {o for a, b in zip(current, balance_up) if a != b for o in (a, b)}
    busy -= {None, CRUSH_ITEM_NONE}

    # (pgid, items, urgency: fullest nearfull OSD it's leaving or 0, moves data, pg, step_up, cleanup)
    steps = []
    blocked = []        # urgency of each settled PG whose primary has no free slot
    cleanup_waiting = 0  # cleanup steps waiting for balancing on their OSDs
    remaining = 0
    urgent_in_progress = False
    for pgid, final_up in plan.items():
        pg = pgs.get(pgid)
        if pg is None:
            logger.warning(f"PG {pgid} no longer exists; skipping")
            continue
        raw = unapply_upmap_items(pg['up'], pg['upmaps'], is_in)
        to_balance = balance is not None and pgid in balance and pgid not in balanced
        target_up = balance[pgid] if to_balance else final_up
        cleanup = balance is not None and not to_balance
        if pg['up'] == target_up:
            final_items = items_for_up(raw, target_up, is_in)
            if not to_balance and final_items is not None and sorted(pg['upmaps']) == sorted(final_items):
                continue
        remaining += 1
        urgency = max((utilization.get(o, 0) for o in pg['up']
                       if o not in target_up and is_nearfull(o)), default=0)
        if not is_pg_settled(pg):
            if urgency and is_progressing(pg):
                urgent_in_progress = True
            continue
        if pg['up'] == target_up:
            # Placement is right; just drop items that no longer do anything
            items = final_items
        else:
            # A settled PG's every step moves data, so it can't start while its
            # primary has no free slot: don't work the step out (on a large
            # plan, that's most PGs every round)
            primary = pg_primary(pg)
            if max_backfills is not None and primary is not None and local[primary] >= limit(primary):
                blocked.append(urgency)
                continue
            if cleanup and primary in busy:
                cleanup_waiting += 1
                continue
            pool_id = int(pgid.split('.')[0])
            bucket_map = failure_domains.get(pool_id)
            items = next_upmap_step(raw, pg['up'], target_up, is_in, start_fill,
                                    bucket_map.get if bucket_map is not None else None,
                                    spares_for(pool_id, bucket_map), spare_rank, can_start)
            if items is None:
                # No valid smaller step; make the whole move at once
                logger.warning(f"No valid step for {pgid} from {pg['up']} to {target_up}; moving it in one change")
                items = items_for_up(raw, target_up, is_in)
        if items is None:
            logger.warning(f"Can't express {pgid} target {target_up} as upmap items from CRUSH set {raw}; skipping")
            if to_balance:
                balanced.add(pgid)     # go straight for the plan target next round
            continue
        step_up = apply_upmap_items(raw, items, is_in)
        for osd_id in step_up:
            if osd_id not in target_up and osd_id not in pg['up']:
                hops[osd_id] += 1
        moves_data = step_up != pg['up']
        steps.append((pgid, items, urgency, moves_data, pg, step_up, cleanup))

    if urgent_in_progress or any(blocked) or any(s[2] for s in steps):
        go = [s for s in steps if s[2] or not s[3]]
        held = len(steps) - len(go) + sum(1 for u in blocked if not u)
        if held:
            logger.info(f"Holding back {held} step(s) while PGs move data off nearfull OSDs")
        steps = go
        blocked = [u for u in blocked if u]
    def sources(step):
        return [o for o in step[4]['up'] if o not in step[5] and o != CRUSH_ITEM_NONE]

    # OSDs with a step held back for room: steps moving data off them go first
    squeezed = {o for s in steps if s[3] for o in gate.short(s[0], s[4], s[5])} if gate is not None else set()

    def distance(step):
        """How far the step's OSDs are from their goal (FillGate.goal): the most
        any OSD it moves data off is above its goal, or any it moves data to
        is below its own. Without sizes, how full the fullest OSD it leaves is."""
        leaving = sources(step)
        if gate is None:
            return max(map(fill, leaving), default=0)
        arriving = [o for o in step[5] if o not in step[4]['up'] and o != CRUSH_ITEM_NONE]
        return max([fill(o) - gate.goal[o] for o in leaving if o in gate.goal] +
                   [gate.goal[o] - fill(o) for o in arriving if o in gate.goal], default=0)

    def key(n):
        """Lower is first: urgent, then balancing before cleanup, then off a
        squeezed OSD, then for the OSDs furthest from their goal, then off the
        fullest OSD."""
        step = steps[n]
        leaving = sources(step)
        return (-step[2], step[6], not any(o in squeezed for o in leaving), -distance(step),
                -max(map(fill, leaving), default=0), n)

    def in_order():
        """steps, best first. Taking a step brings its OSDs closer to their
        goal, so (but for an OSD that one step leaves and another heads for)
        the others' keys only get worse: a step whose fresh key still isn't
        worse than the best stale one left is the best step left."""
        heap = [key(n) for n in range(len(steps))]
        heapq.heapify(heap)
        while heap:
            n = heapq.heappop(heap)[-1]
            fresh = key(n)
            if heap and fresh > heap[0]:
                heapq.heappush(heap, fresh)
                continue
            yield steps[n]

    # Pick the steps that can start (taking their backfill slots), then send
    # them together. A refused change keeps its slots until the next round.
    batch = {}
    hopping = {}
    waiting = len(blocked)
    too_full = []       # steps with slots that would take an OSD past the fill limit
    moving = False      # whether this round starts any data movement

    def take(pgid, items, pg, step_up, primary, targets):
        if max_backfills is not None:
            if primary is not None:
                local[primary] += 1
            for osd_id in targets:
                remote[osd_id] += 1
        if gate is not None:
            gate.arrive(pgid, targets, [o for o in pg['up'] if o not in step_up and o != CRUSH_ITEM_NONE])
        batch[pgid] = items
        hopping[pgid] = [o for o in step_up if o not in plan[pgid] and o not in pg['up']]

    for pgid, items, _, moves_data, pg, step_up, cleanup in in_order():
        primary = pg_primary(pg)
        targets = [o for o in step_up if o not in pg['acting'] and o != CRUSH_ITEM_NONE]
        if moves_data:
            if cleanup and busy.intersection(targets):
                cleanup_waiting += 1
                continue
            if max_backfills is not None and (
                    (primary is not None and local[primary] >= limit(primary)) or not all(map(can_start, targets))):
                waiting += 1
                continue
            if gate is not None and gate.short(pgid, pg, step_up):
                too_full.append((gate.overshoot(pgid, targets), pgid, items, pg, step_up, primary, targets))
                continue
            moving = True
        take(pgid, items, pg, step_up, primary, targets)
    if cleanup_waiting:
        logger.info(f"{cleanup_waiting} cleanup step(s) waiting for balancing to finish on their OSDs")
    if too_full:
        logger.info(f"{len(too_full)} step(s) held back: they'd take an OSD past {gate.ratio:.0%} full "
                    f"before data moves off it")
        if not moving and gate.idle:
            # Nothing is moving and nothing else can: let the least overshoot through
            _, pgid, items, pg, step_up, primary, targets = min(too_full, key=lambda t: (t[0], t[1]))
            logger.warning(f"{pgid}: starting a step that takes osd(s) {targets} past {gate.ratio:.0%}, "
                           f"since nothing else can move")
            take(pgid, items, pg, step_up, primary, targets)
    accepted = send_upmap_batch(cluster, batch, is_dryrun, logger)
    started = len(accepted)
    for pgid in batch:
        if pgid in accepted:
            for osd_id in hopping[pgid]:
                logger.info(f"{pgid}: moving a shard to osd.{osd_id} temporarily so its other shards "
                            f"can trade failure domains one at a time")
    if waiting:
        logger.info(f"{waiting} PG(s) ready to step are waiting for a free backfill slot "
                    f"on their primary or target OSD (osd_max_backfills)")
    return started, remaining

class FillGate:
    """How full each OSD is and how much room it has for this round's steps
    (see apply_upmap_round()).

    An OSD may hold up to ratio of its size, or what it'll hold once every PG
    is at its plan target (its up set, for PGs not in the plan), if that's
    more. Against that it counts what it holds now (utilization) and every
    shard on its way to it: in a PG's up set but not its acting set, and the
    ones this round starts (arrive()). Sizes are shard bytes (num_bytes, / k
    for EC), so BlueStore overhead isn't counted. With ratio None nothing is
    held back (short() is always empty).

    fill() is how full an OSD will be once the backfills already moving data
    onto and off it (including this round's) land; goal[osd] is how full it
    will be once every PG is at its plan target.
    """

    def __init__(self, plan, pgs, utilization, osd_sizes, shard_divisor, ratio):
        self.pgs, self.shard_divisor, self.ratio, self.size = pgs, shard_divisor, ratio, osd_sizes
        self.used = {o: utilization.get(o, 0) * size for o, size in osd_sizes.items()}
        final = dict(self.used)
        self.pending = Counter()
        self.leaving = Counter()
        for pgid, pg in pgs.items():
            size = self.shard(pgid)
            if not size:
                continue
            up = set(pg['up']) - {CRUSH_ITEM_NONE}
            acting = set(pg['acting']) - {CRUSH_ITEM_NONE}
            for o in up - acting:
                self.pending[o] += size
            for o in acting - up:
                self.leaving[o] += size
            dest = set(plan.get(pgid, pg['up'])) - {CRUSH_ITEM_NONE}
            for o in dest - acting:
                final[o] = final.get(o, 0) + size
            for o in acting - dest:
                final[o] = final.get(o, 0) - size
        self.idle = not self.pending
        # The fraction of its size each OSD holds once the whole plan is done
        self.goal = {o: final.get(o, 0) / size for o, size in osd_sizes.items() if size}
        self.room = {o: (max(ratio * size, final.get(o, 0)) if ratio is not None else math.inf)
                        - self.used[o] - self.pending[o]
                     for o, size in osd_sizes.items()}

    def shard(self, pgid):
        pg = self.pgs[pgid]
        return pg.get('num_bytes', 0) / self.shard_divisor.get(int(pgid.split('.')[0]), 1)

    def short(self, pgid, pg, step_up):
        """The OSDs a step moves pgid to that don't have room for it."""
        size = self.shard(pgid)
        return [o for o in step_up if o not in pg['acting'] and o in self.room and self.room[o] < size]

    def overshoot(self, pgid, targets):
        size = self.shard(pgid)
        return max((size - self.room[o] for o in targets if o in self.room), default=0)

    def fill(self, osd_id):
        """Fraction of osd_id's size it holds once the backfills onto and off it land
        (None if its size isn't known)."""
        size = self.size.get(osd_id)
        if not size:
            return None
        return (self.used[osd_id] + self.pending[osd_id] - self.leaving[osd_id]) / size

    def arrive(self, pgid, targets, sources=()):
        """A step starts moving pgid's shard from sources to targets."""
        size = self.shard(pgid)
        for o in targets:
            if o in self.room:
                self.room[o] -= size
            self.pending[o] += size
        for o in sources:
            self.leaving[o] += size
        if size and targets:
            self.idle = False


def run_upmap_plan(cluster, plan, fingerprint, interval, logger, sleep=time.sleep, failure_domains=None,
                   pool_osds=None, osds=None, max_backfills=None, fill_limit=None):
    """Apply a plan one shard per PG per round, every interval seconds.

    Returns 'done' once every PG is at its target, or 'replan' if OSDs, weights,
    pools or the CRUSH map changed since the plan was made. pool_osds is
    {pool_id: OSDs its CRUSH rule can use}, the candidates for temporary hops.
    With osds (cluster_state['osds']), each round reads every OSD's backfill
    limit (get_backfill_limits(), or max_backfills for all of them) and only
    starts steps whose backfill can start right away.
    Starts nothing while norebalance or nobackfill is set, raises
    PreflightError if the mgr balancer is turned on, and retries a round whose
    queries failed (CephCommandError after MAX_FAILED_ROUNDS in a row).
    """
    round_no = 0
    failed = 0
    described = None
    while True:
        round_no += 1
        try:
            osd_dump = get_osd_dump(cluster)
            if plan_fingerprint(osd_dump) != fingerprint:
                logger.warning("OSDs, weights, pools or the CRUSH map changed since planning; re-planning")
                return 'replan'
            check_balancer_off(cluster)
            blocking = osd_flags(osd_dump) & BACKFILL_BLOCKING_FLAGS
            if blocking:
                logger.warning(f"Round {round_no}: {', '.join(sorted(blocking))} set; "
                               f"not starting any changes until it's unset")
            else:
                in_osds = {o['osd'] for o in osd_dump['osds'] if o['in']}
                limits = None
                if osds is not None:
                    limits = get_backfill_limits(cluster, osd_dump, osds, max_backfills)
                    if describe_backfill_limits(limits) != described:
                        described = describe_backfill_limits(limits)
                        logger.info(f"Backfills per OSD (osd_max_backfills): {described}")
                pg_dump = get_pg_dump(cluster)
                pgs = parse_pg_info(pg_dump, osd_dump)
                started, remaining = apply_upmap_round(
                    cluster, plan, pgs, in_osds.__contains__, False, logger,
                    **round_kwargs(osd_dump, pg_dump, failure_domains, pool_osds, limits, fill_limit))
                logger.info(f"Round {round_no}: started {started} single-shard change(s); "
                            f"{remaining} PG(s) not yet at their target")
                if remaining == 0:
                    logger.info("Every PG is at its target placement")
                    return 'done'
            failed = 0
        except CephCommandError as e:
            failed += 1
            if failed >= MAX_FAILED_ROUNDS:
                raise
            logger.warning(f"Round {round_no}: {e}; trying again next round ({failed}/{MAX_FAILED_ROUNDS})")
        sleep(interval)

def shard_divisors(osd_dump):
    """{pool_id: what a PG's num_bytes is divided by for one shard}: k for EC
    pools (1 if their profile isn't in the osd dump), 1 for replicas."""
    profiles = osd_dump.get('erasure_code_profiles') or {}
    divisors = {}
    for pool in osd_dump['pools']:
        k = 1
        if pool.get('type') == 3:
            try:
                k = int(profiles[pool['erasure_code_profile']]['k'])
            except (KeyError, ValueError, TypeError):
                k = 1
        divisors[pool['pool']] = k
    return divisors

def round_kwargs(osd_dump, pg_dump, failure_domains, pool_osds, limits, fill_limit=None):
    """apply_upmap_round()'s keyword arguments for a round, from fresh osd and pg dumps."""
    up_in_osds = {o['osd'] for o in osd_dump['osds'] if o['in'] and o['up']}
    stats = pg_dump.get('pg_map', {}).get('osd_stats', [])
    return dict(utilization=osd_utilization(pg_dump),
                osd_sizes={s['osd']: s['kb'] * 1024 for s in stats if s.get('kb')} if stats else None,
                shard_divisor=shard_divisors(osd_dump),
                fill_limit=fill_limit,
                nearfull_ratio=osd_dump.get('nearfull_ratio', 0.85),
                failure_domains=failure_domains,
                spare_osds={pool_id: [o for o in osd_ids if o in up_in_osds]
                            for pool_id, osd_ids in (pool_osds or {}).items()},
                max_backfills=limits,
                erasure_pools={p['pool'] for p in osd_dump['pools'] if p.get('type') == 3})

def relief_plan_entries(plan, pgs, report):
    """The plan's entries that move a shard off an OSD blocking a rebuild
    (report['blocking']) and onto none, in pools whose blocked rebuilds
    moving data can make room for (report['relief'])."""
    blocking = report['blocking']
    wanted = {}
    for pgid, target in plan.items():
        pg = pgs.get(pgid)
        if pg is None or int(pgid.split('.')[0]) not in report['relief']:
            continue
        if (set(pg['up']) - set(target)) & blocking and not (set(target) - set(pg['up'])) & blocking:
            wanted[pgid] = target
    return wanted

# A PG shard bigger than this share of the smallest drive its pool uses makes
# balancing coarse: every PG moved shifts that much of a drive
LARGE_PG_FRACTION = 0.03
# Suggested splits aim for PG shards at most this share of that drive
# (about 100 PG shards per full drive)
PG_SPLIT_TARGET = 0.01
DEFAULT_MON_MAX_PG_PER_OSD = 250

def mon_max_pg_per_osd(config_dump):
    """mon_max_pg_per_osd from 'config dump' (mon over global), or Ceph's default."""
    value = None
    for section in ('global', 'mon'):
        for entry in config_dump:
            if entry.get('section') == section and entry.get('name') == 'mon_max_pg_per_osd' and not entry.get('mask'):
                value = entry.get('value')
    try:
        return int(value) if value is not None else DEFAULT_MON_MAX_PG_PER_OSD
    except ValueError:
        return DEFAULT_MON_MAX_PG_PER_OSD

def pg_split_suggestions(cluster_state, osd_dump, max_pg_per_osd=DEFAULT_MON_MAX_PG_PER_OSD):
    """Pools whose PGs are too large to balance well, with a suggested pg_num.

    A pool's PGs are too large when its average PG shard is more than
    LARGE_PG_FRACTION of the smallest in OSD its CRUSH rule uses. The
    suggestion is the smallest power of two that brings the shard to
    PG_SPLIT_TARGET of that drive, capped so the pool's OSDs average no more
    than max_pg_per_osd PG shards (the mons refuse pg_num changes past that).
    Pools are taken largest PG first, and each suggestion's extra PGs count
    against the budget of the pools after it. A pool already splitting is
    judged at its pg_num target.

    Returns [{pool_id, name, pg_num, shard, drive, fraction, suggested (None
    if even doubling doesn't fit), new_fraction, capped, autoscale}].
    """
    pools, osds = cluster_state['pools'], cluster_state['osds']
    dump_pools = {p['pool']: p for p in osd_dump.get('pools', [])}
    shard_sizes = pool_shard_bytes(cluster_state)
    shards_on = Counter(o for pg in cluster_state['pgs'].values() for o in pg['up'] if o != CRUSH_ITEM_NONE)
    candidates = []
    for pool_id, pool in pools.items():
        pool_osds = [o for o in cluster_state['crush_rules'][pool['crush_rule']]['valid_osds']
                     if osds.get(o, {}).get('in') and osds[o].get('size')]
        if not pool_osds:
            continue
        pg_num = max(dump_pools.get(pool_id, {}).get('pg_num_target', pool['pgs']), pool['pgs'], 1)
        shard = shard_sizes[pool_id] * pool['pgs'] / pg_num
        drive = min(osds[o]['size'] for o in pool_osds)
        if shard > drive * LARGE_PG_FRACTION:
            candidates.append((shard / drive, pool_id, pool_osds, pg_num, shard, drive))

    suggestions = []
    for fraction, pool_id, pool_osds, pg_num, shard, drive in sorted(candidates, key=lambda c: (-c[0], c[1])):
        pool = pools[pool_id]
        def average_after(n):
            added = (n - pg_num) * pool['size'] / len(pool_osds)
            return sum(shards_on[o] for o in pool_osds) / len(pool_osds) + added
        target = 1
        while target <= pg_num or shard * pg_num / target > drive * PG_SPLIT_TARGET:
            target *= 2
        suggested = None
        n = 1
        while n <= pg_num:
            n *= 2
        while n <= target and average_after(n) <= max_pg_per_osd:
            suggested = n
            n *= 2
        if suggested is not None:
            for o in pool_osds:
                shards_on[o] += (suggested - pg_num) * pool['size'] / len(pool_osds)
        suggestions.append({
            'pool_id': pool_id, 'name': pool['name'], 'pg_num': pg_num, 'shard': shard, 'drive': drive,
            'fraction': fraction, 'suggested': suggested,
            'new_fraction': shard * pg_num / suggested / drive if suggested else None,
            'capped': suggested != target,
            'autoscale': dump_pools.get(pool_id, {}).get('pg_autoscale_mode') == 'on'})
    return suggestions

def announce_pg_splits(suggestions, max_pg_per_osd=DEFAULT_MON_MAX_PG_PER_OSD):
    """Suggest splitting pools whose PGs are too large (on stdout, every mode)."""
    if not suggestions:
        return
    print(f"{YELLOW}SUGGESTION: {len(suggestions)} pool(s) have PGs too large to balance well: each PG holds more "
          f"than {LARGE_PG_FRACTION:.0%} of the smallest drive the pool uses, so every PG that moves shifts that "
          f"much of a drive, and OSDs can only be evened out that coarsely. Splitting a pool into more PGs gives "
          f"coral finer pieces to balance with:{RESET}")
    for s in suggestions:
        line = (f"  pool '{s['name']}' ({s['pool_id']}): {s['pg_num']} PGs of {format_bytes(s['shard'])} per shard, "
                f"{s['fraction']:.1%} of a {format_bytes(s['drive'])} drive")
        if s['suggested'] is None:
            line += (f"; it can't be split without passing mon_max_pg_per_osd ({max_pg_per_osd}) PG shards per "
                     f"OSD: add OSDs, or merge or delete other pools' PGs, first")
        else:
            line += (f" -> pg_num {s['suggested']} ({s['new_fraction']:.1%})"
                     + (f", as far as mon_max_pg_per_osd ({max_pg_per_osd}) allows" if s['capped'] else ""))
            if s['autoscale']:
                line += (f" (the PG autoscaler is on for this pool and would shrink it back: first run "
                         f"'ceph osd pool set {s['name']} pg_autoscale_mode warn')")
            line += f": --split {s['name']}:{s['suggested']}"
        print(f"{YELLOW}{line}{RESET}")
    print(f"{YELLOW}With --split POOL:PG_NUM, coral starts the split and speeds it up, then balances the smaller "
          f"PGs.{RESET}")

def parse_split_goals(specs, osd_dump, cluster_state, max_pg_per_osd=DEFAULT_MON_MAX_PG_PER_OSD, merge_goals=()):
    """{pool_id: pg_num} from --split POOL:PG_NUM options; PreflightError if one can't be done.

    Refuses a pool whose PG autoscaler is on (it would shrink it back), whose
    pg_num_max is lower, that's merging (or named in --merge), or whose OSDs
    would average more than max_pg_per_osd PG shards: the mons refuse that.
    """
    pools = osd_dump['pools']
    by_name = {pool['pool_name']: pool for pool in pools}
    by_id = {str(pool['pool']): pool for pool in pools}
    merging = merging_pools(osd_dump)
    goals = {}
    added = Counter()       # PG shards the splits so far add to each OSD
    for spec in specs or ():
        name, sep, number = spec.rpartition(':')
        if not sep or not number.isdigit():
            raise PreflightError(f"--split {spec}: expected POOL:PG_NUM")
        pool = by_name.get(name) or by_id.get(name)
        if pool is None:
            raise PreflightError(f"--split {spec}: there's no pool '{name}'")
        goal, pname, pool_id = int(number), pool['pool_name'], pool['pool']
        current = max(pool['pg_num'], pool.get('pg_num_target', pool['pg_num']))
        if goal < current or goal == pool['pg_num']:
            raise PreflightError(f"--split {spec}: pool '{pname}' has {current} PGs; splitting needs more")
        if pool.get('pg_autoscale_mode') == 'on':
            raise PreflightError(f"--split {spec}: the PG autoscaler is on for pool '{pname}' and would shrink it "
                                 f"back. Turn it off first ('ceph osd pool set {pname} pg_autoscale_mode warn').")
        pg_num_max = (pool.get('options') or {}).get('pg_num_max') or 0
        if pg_num_max and pg_num_max < goal:
            raise PreflightError(f"--split {spec}: pool '{pname}' has pg_num_max {pg_num_max}. Raise it first "
                                 f"('ceph osd pool set {pname} pg_num_max {goal}').")
        if pool_id in merging or pool_id in merge_goals:
            raise PreflightError(f"--split {spec}: pool '{pname}' is merging")
        average = pg_shards_per_osd_after(cluster_state, pool_id, goal, added)
        if average is not None and average > max_pg_per_osd:
            raise PreflightError(f"--split {spec}: the pool's OSDs would average {average:.0f} PG shards"
                                 + (" (with the other splits)" if goals else "") +
                                 f", past mon_max_pg_per_osd ({max_pg_per_osd}), and the mons would refuse it")
        goals[pool_id] = goal
        pool_osds = split_pool_osds(cluster_state, pool_id)
        for o in pool_osds:
            added[o] += (goal - cluster_state['pools'][pool_id]['pgs']) * cluster_state['pools'][pool_id]['size'] \
                / len(pool_osds)
    return goals

def split_pool_osds(cluster_state, pool_id):
    """The in OSDs pool_id's CRUSH rule can use."""
    pool, osds = cluster_state['pools'][pool_id], cluster_state['osds']
    return {o for o in cluster_state['crush_rules'][pool['crush_rule']]['valid_osds'] if osds.get(o, {}).get('in')}

def pg_shards_per_osd_after(cluster_state, pool_id, pg_num, added=None):
    """Average PG shards (all pools) on pool_id's in OSDs once it has pg_num
    PGs, plus added ({osd: shards} from other splits), or None if it has none."""
    pool = cluster_state['pools'][pool_id]
    pool_osds = split_pool_osds(cluster_state, pool_id)
    if not pool_osds:
        return None
    shards = sum(1 for pg in cluster_state['pgs'].values() for o in pg['up'] if o in pool_osds)
    shards += sum((added or {}).get(o, 0) for o in pool_osds)
    return (shards + (pg_num - pool['pgs']) * pool['size']) / len(pool_osds)

def start_splits(cluster, osd_dump, goals, is_dryrun, logger):
    """Raise pg_num for --split goals. Returns {pool_id: pool} as splitting_pools()
    would see them once started (for the dry run, which sends nothing; it
    prints the commands with print_split_starts())."""
    pools = {pool['pool']: pool for pool in osd_dump['pools']}
    started = {}
    for pool_id, goal in goals.items():
        pool = pools[pool_id]
        if goal & (goal - 1):
            print(f"{YELLOW}WARNING: --split {pool['pool_name']}:{goal}: {goal} isn't a power of two, so the "
                  f"pool's PGs will hold different amounts of data (and Ceph warns about it).{RESET}")
        if pool.get('pg_num_target', pool['pg_num']) != goal and not is_dryrun:
            if not set_pool_pg_num(cluster, pool['pool_name'], goal, False, logger):
                raise CephCommandError(f"'ceph osd pool set {pool['pool_name']} pg_num {goal}' was refused; "
                                       f"see the log")
        started[pool_id] = {**pool, 'pg_num_target': goal, 'pg_placement_num_target': goal}
    return started

def print_split_starts(osd_dump, goals, logger):
    """Dry run: the commands --split would start the splits with."""
    pools = {pool['pool']: pool for pool in osd_dump['pools']}
    todo = {pool_id: goal for pool_id, goal in goals.items()
            if pools[pool_id].get('pg_num_target', pools[pool_id]['pg_num']) != goal}
    if todo:
        print(f"# Start the split(s):")
        for pool_id, goal in todo.items():
            set_pool_pg_num(None, pools[pool_id]['pool_name'], goal, True, logger)

def simple_rule(rule):
    """(take item name, failure-domain type) for a rule that's just take ->
    choose(leaf) -> emit, choosing OSDs (chooseleaf, or choose type osd), or None."""
    steps = [st for st in rule.get('steps', []) if not st.get('op', '').startswith('set_')]
    if (len(steps) != 3 or steps[0].get('op') != 'take' or steps[2].get('op') != 'emit'
            or not steps[1].get('op', '').startswith(('choose_', 'chooseleaf_'))):
        return None
    if steps[1]['op'].startswith('choose_') and steps[1].get('type') != 'osd':
        return None     # chooses buckets, not OSDs
    return steps[0].get('item_name'), steps[1].get('type')

def domain_bucket_of(cluster_state, fd_type):
    """osd -> bucket of type fd_type ('osd': the OSD itself)."""
    if fd_type == 'osd':
        return lambda osd_id: osd_id
    return cluster_state['osd_bucket_maps'].get(fd_type, {}).get

def parse_domain_goals(fd_specs, rule_specs, osd_dump, cluster_state, busy_pools=()):
    """{pool_id: target} from --failure-domain POOL:TYPE and --crush-rule POOL:RULE.

    A target is {pool, rule_name, rule_id (None if coral creates it), type,
    old_type, valid_osds, create (mon commands that create the rule)}.
    PreflightError if a change can't be done: the pool's current rule (for
    --failure-domain) or the new rule isn't a simple take/choose/emit rule,
    the new rule targets other OSDs or the wrong pool type, fewer buckets of
    the new type than the pool has shards, a bucket that would pass
    backfillfull holding its share, or the pool is busy (busy_pools:
    splitting or merging).
    """
    pools = osd_dump['pools']
    by_name = {pool['pool_name']: pool for pool in pools}
    by_id = {str(pool['pool']): pool for pool in pools}
    rules = cluster_state['crush_rules']
    rules_by_name = {rule['name']: (rule_id, rule) for rule_id, rule in rules.items()}
    goals = {}
    specs = [('--failure-domain', spec) for spec in fd_specs or ()] + [('--crush-rule', spec) for spec in rule_specs or ()]
    for flag, spec in specs:
        name, sep, value = spec.rpartition(':')
        if not sep or not value:
            raise PreflightError(f"{flag} {spec}: expected POOL:{'TYPE' if flag == '--failure-domain' else 'RULE'}")
        pool = by_name.get(name) or by_id.get(name)
        if pool is None:
            raise PreflightError(f"{flag} {spec}: there's no pool '{name}'")
        pool_id, pname = pool['pool'], pool['pool_name']
        if pool_id in goals:
            raise PreflightError(f"{flag} {spec}: pool '{pname}' already has a failure-domain change")
        if pool_id in busy_pools:
            raise PreflightError(f"{flag} {spec}: pool '{pname}' is splitting or merging; change it after that")
        old_rule = rules[pool['crush_rule']]
        old = simple_rule(old_rule)
        old_type = old[1] if old else get_rule_failure_domain(old_rule)
        valid = set(old_rule['valid_osds'])
        if flag == '--failure-domain':
            if old is None:
                raise PreflightError(f"{flag} {spec}: pool '{pname}' uses rule '{old_rule['name']}', which isn't a "
                                     f"simple take/choose/emit rule; create the new rule yourself and use --crush-rule")
            fd_type = value
            if fd_type == old_type:
                raise PreflightError(f"{flag} {spec}: pool '{pname}' already uses failure domain {fd_type}")
            if fd_type != 'osd' and fd_type not in cluster_state['osd_bucket_maps']:
                raise PreflightError(f"{flag} {spec}: there are no CRUSH buckets of type '{fd_type}'")
            root, _, device_class = old[0].partition('~')
            rule_name = f"{pname}-{fd_type}"
            rule_id, create = None, []
            if rule_name in rules_by_name:
                rule_id, existing = rules_by_name[rule_name]
                if simple_rule(existing) != (old[0], fd_type) or existing.get('type') != pool['type']:
                    raise PreflightError(f"{flag} {spec}: a different rule named '{rule_name}' exists already")
            elif pool['type'] == 1:
                create = [{'prefix': 'osd crush rule create-replicated', 'name': rule_name, 'root': root,
                           'type': fd_type, **({'class': device_class} if device_class else {})}]
            else:
                profile = dict(osd_dump.get('erasure_code_profiles', {}).get(pool.get('erasure_code_profile'), {}))
                if not profile:
                    raise PreflightError(f"{flag} {spec}: can't find the erasure-code profile of pool '{pname}'")
                existing = osd_dump.get('erasure_code_profiles', {}).get(rule_name)
                profile.update({'crush-failure-domain': fd_type, 'crush-root': root,
                                'crush-device-class': device_class})
                if existing is not None and existing != profile:
                    raise PreflightError(f"{flag} {spec}: a different erasure-code profile named '{rule_name}' "
                                         f"exists already")
                create = ([] if existing is not None else
                          [{'prefix': 'osd erasure-code-profile set', 'name': rule_name,
                            'profile': [f"{k}={v}" for k, v in profile.items()]}]) + \
                         [{'prefix': 'osd crush rule create-erasure', 'name': rule_name, 'profile': rule_name}]
        else:
            if value not in rules_by_name:
                raise PreflightError(f"{flag} {spec}: there's no CRUSH rule '{value}'")
            rule_id, rule = rules_by_name[value]
            new = simple_rule(rule)
            if new is None:
                raise PreflightError(f"{flag} {spec}: rule '{value}' isn't a simple take/choose/emit rule")
            if rule.get('type') != pool['type']:
                raise PreflightError(f"{flag} {spec}: rule '{value}' is for "
                                     f"{'erasure-coded' if rule.get('type') == 3 else 'replicated'} pools")
            if rule_id == pool['crush_rule']:
                raise PreflightError(f"{flag} {spec}: pool '{pname}' already uses rule '{value}'")
            if set(rule['valid_osds']) != valid:
                raise PreflightError(f"{flag} {spec}: rule '{value}' places data on other OSDs than the current rule of pool "
                                     f"'{pname}'; coral only changes the failure domain, not the root or device class")
            rule_name, fd_type, create = value, new[1], []
        target = {'pool': pname, 'rule_name': rule_name, 'rule_id': rule_id, 'type': fd_type,
                  'old_type': old_type, 'valid_osds': valid, 'create': create}
        check_domain_capacity(cluster_state, pool_id, target, flag, spec)
        goals[pool_id] = target
    return goals

def check_domain_capacity(cluster_state, pool_id, target, flag, spec):
    """PreflightError if the new failure domain can't hold the pool: fewer
    buckets than shards per PG, or a bucket whose share (at most one shard
    of each PG, capped_ideals()) would take it past backfillfull."""
    osds, pool = cluster_state['osds'], cluster_state['pools'][pool_id]
    bucket_of = domain_bucket_of(cluster_state, target['type'])
    usable = [o for o in target['valid_osds'] if osds.get(o, {}).get('in') and osds[o].get('up')
              and osds[o].get('crush_weight', 0) >= 0.0001]
    buckets = {bucket_of(o) for o in usable if bucket_of(o) is not None}
    if len(buckets) < pool['size']:
        raise PreflightError(f"{flag} {spec}: pool '{target['pool']}' needs {pool['size']} {target['type']}s with "
                             f"OSDs that are up and in, and only {len(buckets)} have them")
    if not all('used' in osds[o] and osds[o].get('size') for o in usable):
        return
    hard = min(cluster_state.get('backfillfull_ratio', 0.90), cluster_state.get('full_ratio', 0.95))
    shard = pool_shard_bytes(cluster_state)[pool_id]
    here = Counter()    # this pool's bytes on each OSD now
    for pgid, pg in cluster_state['pgs'].items():
        if int(pgid.split('.')[0]) == pool_id:
            for o in pg['acting']:
                if o != CRUSH_ITEM_NONE:
                    here[o] += shard_bytes(cluster_state, pgid)
    ideals = capped_ideals({o: osds[o]['crush_weight'] for o in usable},
                           {o: bucket_of(o) for o in usable if bucket_of(o) is not None}, pool['pgs'], pool['size'])
    need, room = Counter(), Counter()
    for o in usable:
        need[bucket_of(o)] += osds[o]['used'] - here[o] + ideals[o] * shard
        room[bucket_of(o)] += osds[o]['size'] * hard
    over = sorted(str(b) for b in need if need[b] > room[b])
    if over:
        raise PreflightError(f"{flag} {spec}: under failure domain {target['type']}, {', '.join(over[:5])}"
                             + (f" and {len(over) - 5} more" if len(over) > 5 else "") +
                             f" would pass backfillfull ({hard:.0%}) holding its share of pool '{target['pool']}' "
                             f"(each PG puts at most one shard in a {target['type']})")

def domain_plan(pgs, pool_id, target, cluster_state, picker, chosen, is_in):
    """Where pool_id's PGs have to be before switching to target's rule.

    Each PG keeps every shard it can (emptiest OSD first) whose OSD is
    usable and in a new-type bucket no kept shard uses; the others move to
    OSDs picked by picker (TargetPicker) in buckets the PG doesn't use under
    the new failure domain, nor under the current one: the mon checks every
    step against the current rule until the switch. Destinations are kept
    in chosen across rounds while they're still valid.

    Returns (plan {pgid: target up set}, {'pgs', 'ready', 'stuck'}): ready
    PGs are settled where they need to be; stuck ones have no valid
    destination (they move after the switch, the normal way).
    """
    osds = cluster_state['osds']
    new_b = domain_bucket_of(cluster_state, target['type'])
    old_b = domain_bucket_of(cluster_state, target['old_type'] or 'osd')
    valid = target['valid_osds']
    groups = picker.groups(('domain', pool_id), valid, (lambda o: None) if target['type'] == 'osd' else new_b)
    plan, status = {}, {'pgs': 0, 'ready': 0, 'stuck': 0}

    def fraction(osd_id):
        osd = osds.get(osd_id, {})
        return osd.get('used', 0) / osd['size'] if osd.get('size') else 1.0

    for pgid in sorted((g for g in pgs if int(g.split('.')[0]) == pool_id), key=pg_seed):
        pg = pgs[pgid]
        status['pgs'] += 1
        up = list(pg['up'])
        size = shard_bytes(cluster_state, pgid) if pgid in cluster_state['pgs'] else 0
        kept, new_used = {}, set()
        for i in sorted(range(len(up)), key=lambda i: (fraction(up[i]), i)):
            o = up[i]
            if o != CRUSH_ITEM_NONE and o in valid and picker.usable(o) and new_b(o) is not None \
                    and new_b(o) not in new_used:
                kept[i] = o
                new_used.add(new_b(o))
        goal = list(up)
        stuck = False
        for i in range(len(up)):
            if i in kept:
                continue
            others = [goal[j] for j in range(len(up)) if j in kept or (j < i and j not in kept)]
            old_taken = {old_b(o) for o in others}

            def old_ok(osd_id):
                return old_b(osd_id) not in old_taken

            prev = chosen.get((pgid, i))
            if (prev is not None and prev in valid and picker.usable(prev) and prev not in others
                    and new_b(prev) not in {new_b(o) for o in others} and old_ok(prev)):
                osd_id = prev
            else:
                osd_id = picker.pick(groups, size, others, new_b, extra_ok=old_ok)
            if osd_id is None:
                stuck = True
                break
            goal[i] = osd_id
            chosen[(pgid, i)] = osd_id
            if i >= len(pg['acting']) or pg['acting'][i] != osd_id:
                picker.add(osd_id, size)    # data still has to get there
        if stuck or items_for_up(unapply_upmap_items(up, pg['upmaps'], is_in), goal, is_in) is None:
            status['stuck'] += 1
            continue
        if goal == up == pg['acting'] and is_pg_settled(pg):
            status['ready'] += 1
        else:
            plan[pgid] = goal
    return plan, status

def pool_pg_stats(cluster, logger, pool_name, osd_dump):
    """{pgid: {up, acting, state, upmaps, reported_epoch}} for one pool, from
    'pg ls-by-pool' (falling back to the full pg dump)."""
    try:
        reply = mon_json(cluster, 'pg ls-by-pool', poolstr=pool_name)
        stats = reply.get('pg_stats') if isinstance(reply, dict) else reply
    except CephCommandError:
        stats = None
    if not isinstance(stats, list):
        pool_id = next(p['pool'] for p in osd_dump['pools'] if p['pool_name'] == pool_name)
        stats = [pg for pg in get_pg_dump(cluster)['pg_map']['pg_stats'] if int(pg['pgid'].split('.')[0]) == pool_id]
    upmaps = {u['pgid']: [(m['from'], m['to']) for m in u['mappings']] for u in osd_dump.get('pg_upmap_items', [])}
    return {pg['pgid']: {'up': list(pg['up']), 'acting': list(pg['acting']), 'state': pg['state'].split('+'),
                         'upmaps': upmaps.get(pg['pgid'], []), 'reported_epoch': pg.get('reported_epoch', 0)}
            for pg in stats}

def send_mon(cluster, cmd, text, logger, ok_codes=(0,)):
    """Send a mon command that changes something; CephCommandError if it fails."""
    logger.info(f"Running {text}")
    ret, output, errs = cluster.mon_command(json.dumps({**cmd, 'format': 'json'}), b'', timeout=5)
    if ret not in ok_codes:
        raise CephCommandError(f"'{text}' failed ({ret}): {errs}")

def create_commands_text(target):
    """The ceph commands that create target's rule, as text."""
    lines = []
    for cmd in target['create']:
        if cmd['prefix'] == 'osd crush rule create-replicated':
            lines.append(f"ceph osd crush rule create-replicated {cmd['name']} {cmd['root']} {cmd['type']}"
                         + (f" {cmd['class']}" if cmd.get('class') else ""))
        elif cmd['prefix'] == 'osd erasure-code-profile set':
            lines.append(f"ceph osd erasure-code-profile set {cmd['name']} {' '.join(cmd['profile'])}")
        else:
            lines.append(f"ceph osd crush rule create-erasure {cmd['name']} {cmd['profile']}")
    return lines

def switch_rule(cluster, pool_id, target, logger, sleep=time.sleep, poll=2, timeout=300):
    """Switch a pool whose PGs already fit target's rule over to it.

    Creates the rule if needed, sets norebalance (unless it's set already),
    switches the pool's crush_rule, then pins every PG where its data is
    (pin_items() against the new failure domain) once Ceph has reported it
    under the new rule, and finally unsets norebalance, even on errors or
    Ctrl-C, if coral set it. Gives up waiting for reports after timeout
    seconds (the flag is still unset).
    """
    for cmd, text in zip(target['create'], create_commands_text(target)):
        send_mon(cluster, cmd, text, logger, ok_codes=(0, -17))     # -EEXIST: already there
    set_flag = 'norebalance' not in osd_flags(get_osd_dump(cluster))
    new_b = None
    try:
        if set_flag:
            send_mon(cluster, {'prefix': 'osd set', 'key': 'norebalance'}, "ceph osd set norebalance", logger)
        send_mon(cluster, {'prefix': 'osd pool set', 'pool': target['pool'], 'var': 'crush_rule',
                           'val': target['rule_name']},
                 f"ceph osd pool set {target['pool']} crush_rule {target['rule_name']}", logger)
        osd_dump = get_osd_dump(cluster)
        switched = osd_dump['epoch']
        state = get_cluster_state(cluster, logger, osd_dump)
        new_b = domain_bucket_of(state, target['type'])
        replicated = state['pools'][pool_id]['type'] == 'replica'
        osds = state['osds']
        def is_in(osd_id):
            return osds.get(osd_id, {}).get('in', 0) != 0
        for _ in range(max(1, int(timeout / poll))):
            osd_dump = get_osd_dump(cluster)
            stats = pool_pg_stats(cluster, logger, target['pool'], osd_dump)
            waiting = [pgid for pgid, pg in stats.items() if pg['reported_epoch'] < switched]
            pins = {}
            for pgid, pg in stats.items():
                if pgid in waiting or pg['up'] == pg['acting']:
                    continue
                items = pin_items(pg, replicated, is_in, new_b)
                if items is not None:
                    pins[pgid] = items
            pinned = len(send_upmap_batch(cluster, pins, False, logger))
            logger.info(f"Switching pool '{target['pool']}': pinned {pinned} PG(s); {len(waiting)} not reported "
                        f"under the new rule yet")
            if not waiting and not pinned:
                break
            sleep(poll)
        else:
            logger.warning(f"Gave up waiting for the PGs of pool '{target['pool']}' to report under the new rule; "
                           f"the rest backfill to their new placement")
    finally:
        if set_flag:
            send_mon(cluster, {'prefix': 'osd unset', 'key': 'norebalance'}, "ceph osd unset norebalance", logger)
    return new_b

def domain_goals_left(osd_dump, goals):
    """The failure-domain changes in goals not done yet: the pool doesn't use the new rule."""
    pools = {pool['pool']: pool for pool in osd_dump['pools']}
    return {pool_id: target for pool_id, target in (goals or {}).items()
            if pool_id in pools and not target.get('done')
            and (target['rule_id'] is None or pools[pool_id]['crush_rule'] != target['rule_id'])}

def domain_round(cluster, osd_dump, pgs, goals, cluster_state, chosen, is_in, is_dryrun, logger, round_args):
    """One round of moving data ahead of failure-domain changes. Returns
    (steps started, {pool_id: status}, [pool_ids ready to switch])."""
    picker = TargetPicker(cluster_state)
    plan, progress, ready = {}, {}, []
    for pool_id, target in goals.items():
        pool_plan, status = domain_plan(pgs, pool_id, target, cluster_state, picker, chosen, is_in)
        progress[pool_id] = status
        plan.update(pool_plan)
        if not pool_plan and status['pgs']:
            ready.append(pool_id)
    started = 0
    if plan:
        started, _ = apply_upmap_round(cluster, plan, pgs, is_in, is_dryrun, logger, **round_args)
    return started, progress, ready, plan

def describe_domain_change(target):
    return (f"{target['old_type']} -> {target['type']} (rule '{target['rule_name']}'"
            + (", which coral creates)" if target['create'] else ")"))

def announce_domain_changes(goals, is_dryrun=True):
    """Tell the user (on stdout, even with --preview) how coral changes failure domains."""
    if not goals:
        return
    print(f"{YELLOW}NOTE: {len(goals)} pool(s) are changing failure domain:{RESET}")
    for pool_id, target in goals.items():
        print(f"{YELLOW}  pool '{target['pool']}' ({pool_id}): {describe_domain_change(target)}{RESET}")
    lead = "With --apply, coral makes" if is_dryrun else "Coral is making"
    print(f"{YELLOW}{lead} the change(s) before balancing anything. Switching the CRUSH rule directly gives every "
          f"PG a new placement and moves all of the pool's data at once. Instead, coral first moves only the shards "
          f"that would break the new rule (e.g. two shards of a PG in one rack), one shard at a time as backfill slots "
          f"free up, keeping every PG valid under the current rule too. Once every PG fits both, it creates the rule "
          f"if needed, sets norebalance, switches the pool to the new rule, pins every PG where its data already is "
          f"(like upmap-remapped) and unsets norebalance, so nothing is misplaced. Balancing under the new rule "
          f"starts after that.{RESET}")

def print_domain_holds(cluster_state, osd_dump, goals, logger, max_backfills=None):
    """Dry run: this round's pre-moves, where each change stands, and the switch that follows."""
    osds = cluster_state['osds']
    def is_in(osd_id):
        return osds.get(osd_id, {}).get('in', 0) != 0
    round_args = round_kwargs(osd_dump, {'pg_map': {}}, pool_failure_domains(cluster_state),
                              pool_rule_osds(cluster_state), max_backfills)
    pgs = cluster_state['pgs']
    _, progress, _, plan = domain_round(None, osd_dump, pgs, goals, cluster_state, {}, is_in, True, logger,
                                        round_args)
    for pool_id, status in progress.items():
        target = goals[pool_id]
        mine = {pgid: up for pgid, up in plan.items() if int(pgid.split('.')[0]) == pool_id}
        moves = sum(sum(1 for a, b in zip(pgs[pgid]['up'], up) if a != b) for pgid, up in mine.items())
        moving = sum(1 for pgid, up in mine.items() if up != pgs[pgid]['up'])
        print(f"# pool '{target['pool']}' ({pool_id}), {describe_domain_change(target)}: {status['ready']} of "
              f"{status['pgs']} PG(s) fit the new rule already, {moving} to move first ({moves} shard move(s))"
              + (f", {len(mine) - moving} waiting for their backfill to finish" if len(mine) > moving else "")
              + (f", {status['stuck']} with nowhere valid to go (they move after the switch)" if status['stuck'] else ""))
        print(f"# Then, once they're in place:")
        for line in create_commands_text(target):
            print(line)
        print(f"ceph osd set norebalance")
        print(f"ceph osd pool set {target['pool']} crush_rule {target['rule_name']}")
        print(f"# (pin every PG of the pool to its acting set)")
        print(f"ceph osd unset norebalance")
    print(f"# With --apply, coral moves the data every {SPLIT_INTERVAL}s, switches each pool once its PGs are in "
          f"place, then plans and applies the balance.")

def merging_pools(osd_dump):
    """{pool_id: pool} from osd dump for pools whose pg_num is being lowered."""
    return {pool['pool']: pool for pool in osd_dump['pools']
            if pool.get('pg_num_target', pool['pg_num']) < pool['pg_num']}

def pg_seed(pgid):
    """The placement seed (ps) of a pgid like '5.ff'."""
    return int(pgid.split('.')[1], 16)

def merge_parent(ps):
    """The PG ps merges into when pg_num drops below ps + 1: ps with its top bit
    cleared (pg_t::get_parent()), e.g. 0xff -> 0x7f."""
    return ps & ~(1 << (ps.bit_length() - 1))

def merge_ready(ps, pg_num):
    """Whether every PG that merges into ps has done so (none is below pg_num),
    so ps itself can move to the PG it merges into."""
    return ps + (1 << ps.bit_length()) >= pg_num

def merge_stage(pg_num, goal):
    """The lowest pg_num, not below goal, that the pool can merge down to with
    PGs that are all ready (merge_ready()) now."""
    ps = pg_num - 1
    while ps >= goal and merge_ready(ps, pg_num):
        ps -= 1
    return ps + 1

def merge_plan(pgs, pool_id, pg_num, goal, is_in):
    """Where the PGs of a merging pool's current stage have to be before they merge.

    A PG merges into its parent only when both are active+clean on exactly
    the same OSDs, and the parent has no upmap items. So each source PG of
    the stage (merge_stage()) goes to its parent's CRUSH placement, and the
    parent drops its upmap items and goes back to that placement too. When
    pgp_num then drops, the source's CRUSH placement becomes the parent's:
    every OSD its items map to is already in it, so none of them apply, and
    nothing moves.

    Returns (plan {pgid: target up set}, stage, {'sources', 'ready', 'stuck'})
    where ready counts sources colocated with a clean parent, and stuck
    counts sources whose target can't be expressed as upmap items (Ceph
    moves those itself when pgp_num drops). Sources are highest first, the
    order the mgr merges them.
    """
    stage = merge_stage(pg_num, goal)
    plan = {}
    status = {'sources': 0, 'ready': 0, 'stuck': 0}
    for ps in range(pg_num - 1, stage - 1, -1):
        source, parent = f"{pool_id}.{ps:x}", f"{pool_id}.{merge_parent(ps):x}"
        if source not in pgs or parent not in pgs:
            continue
        status['sources'] += 1
        src, par = pgs[source], pgs[parent]
        target = unapply_upmap_items(par['up'], par['upmaps'], is_in)
        if CRUSH_ITEM_NONE in target or len(target) != len(src['up']):
            status['stuck'] += 1
            continue
        if par['upmaps'] or par['up'] != target:
            plan.setdefault(parent, target)
        if items_for_up(unapply_upmap_items(src['up'], src['upmaps'], is_in), target, is_in) is None:
            status['stuck'] += 1
            continue
        if src['up'] != target or src['acting'] != target:
            plan[source] = target
        elif not par['upmaps'] and par['up'] == par['acting'] == target:
            status['ready'] += 1
    return plan, stage, status

def merge_goals_left(osd_dump, goals):
    """{pool_id: goal pg_num} for every pool still merging: lowered pg_num
    targets, and the --merge goals coral hasn't reached yet."""
    left = {pool_id: pool['pg_num_target'] for pool_id, pool in merging_pools(osd_dump).items()}
    pools = {pool['pool']: pool for pool in osd_dump['pools']}
    for pool_id, goal in (goals or {}).items():
        if pool_id in pools and pools[pool_id]['pg_num'] > goal:
            left[pool_id] = min(goal, left.get(pool_id, goal))
    return left

def set_pool_pg_num(cluster, name, pg_num, is_dryrun, logger):
    """'ceph osd pool set NAME pg_num N'. Returns False if the mon refused."""
    text = f"ceph osd pool set {name} pg_num {pg_num}"
    if is_dryrun:
        print(text)
        return True
    logger.info(f"Setting {text}")
    cmd = {'prefix': 'osd pool set', 'pool': name, 'var': 'pg_num', 'val': str(pg_num), 'format': 'json'}
    ret, output, errs = cluster.mon_command(json.dumps(cmd), b'', timeout=5)
    if ret != 0:
        logger.error(f"'{text}' failed ({ret}): {errs}")
        return False
    return True

def merge_round(cluster, osd_dump, pgs, goals, is_in, is_dryrun, logger, round_args):
    """One round of driving the merges in goals ({pool_id: goal pg_num}, from
    merge_goals_left()). Returns (steps started, {pool_id: (stage, status)}).

    Each pool's stage (merge_plan()) is stepped toward its targets with
    apply_upmap_round(): one shard per PG, only where a backfill slot is
    free. A PG whose data is already where it should be but whose up set
    isn't (e.g. its upmap items changed under it) gets its items fixed
    straight away. For a pool coral is merging itself (pg_num target not
    lowered yet), once every source of the stage sits with its parent,
    coral lowers pg_num to the stage, and the mgr merges them.
    """
    pools = {pool['pool']: pool for pool in osd_dump['pools']}
    plan, progress, fixes = {}, {}, {}
    for pool_id, goal in goals.items():
        pool = pools[pool_id]
        pool_plan, stage, status = merge_plan(pgs, pool_id, pool['pg_num'], goal, is_in)
        progress[pool_id] = (stage, status)
        for pgid, target in pool_plan.items():
            pg = pgs[pgid]
            if pg['acting'] == target and pg['up'] != target and 'active' in pg['state']:
                items = items_for_up(unapply_upmap_items(pg['up'], pg['upmaps'], is_in), target, is_in)
                if items is not None:
                    fixes[pgid] = items
                    continue
            plan[pgid] = target
        if (not pool_plan and pool.get('pg_num_target', pool['pg_num']) == pool['pg_num'] and stage < pool['pg_num']
                and status['ready'] + status['stuck'] == status['sources']):
            if set_pool_pg_num(cluster, pool['pool_name'], stage, is_dryrun, logger) and not is_dryrun:
                pool['pg_num_target'] = stage
    send_upmap_batch(cluster, fixes, is_dryrun, logger)
    started = 0
    if plan:
        started, _ = apply_upmap_round(cluster, plan, pgs, is_in, is_dryrun, logger, **round_args)
    return started, progress

def merge_progress(pool, goal, stage=None, status=None):
    text = (f"pool '{pool['pool_name']}' ({pool['pool']}): pg_num {pool['pg_num']} -> {goal}, "
            f"pgp_num {pool.get('pg_placement_num', pool['pg_num'])}")
    if status is not None:
        text += (f"; merging down to {stage} next: {status['ready']} of {status['sources']} PG(s) in place"
                 + (f", {status['stuck']} left to Ceph" if status['stuck'] else ""))
    return text

def parse_merge_goals(specs, osd_dump):
    """{pool_id: pg_num} from --merge POOL:PG_NUM options; PreflightError if one can't be done."""
    pools = osd_dump['pools']
    by_name = {pool['pool_name']: pool for pool in pools}
    by_id = {str(pool['pool']): pool for pool in pools}
    splitting = splitting_pools(osd_dump)
    goals = {}
    for spec in specs or ():
        name, sep, number = spec.rpartition(':')
        if not sep or not number.isdigit():
            raise PreflightError(f"--merge {spec}: expected POOL:PG_NUM")
        pool = by_name.get(name) or by_id.get(name)
        if pool is None:
            raise PreflightError(f"--merge {spec}: there's no pool '{name}'")
        goal, current, pname = int(number), pool['pg_num'], pool['pool_name']
        if not 1 <= goal < current:
            raise PreflightError(f"--merge {spec}: pool '{pname}' has {current} PGs; merging needs fewer")
        if pool.get('pg_autoscale_mode') == 'on':
            raise PreflightError(f"--merge {spec}: the PG autoscaler is on for pool '{pname}' and would undo the "
                                 f"merge. Turn it off first ('ceph osd pool set {pname} pg_autoscale_mode warn').")
        pg_num_min = (pool.get('options') or {}).get('pg_num_min') or 0
        if pg_num_min > goal:
            raise PreflightError(f"--merge {spec}: pool '{pname}' has pg_num_min {pg_num_min}. Lower it first "
                                 f"('ceph osd pool set {pname} pg_num_min {goal}').")
        if pool['pool'] in splitting:
            raise PreflightError(f"--merge {spec}: pool '{pname}' is splitting")
        target = pool.get('pg_num_target', current)
        if target < current and target != goal:
            raise PreflightError(f"--merge {spec}: pool '{pname}' is already merging to {target} PGs")
        goals[pool['pool']] = goal
    return goals

def announce_merges(osd_dump, goals, is_dryrun=True):
    """Tell the user (on stdout, even with --preview) how coral runs the merges."""
    left = merge_goals_left(osd_dump, goals)
    if not left:
        return
    pools = {pool['pool']: pool for pool in osd_dump['pools']}
    print(f"{YELLOW}NOTE: {len(left)} pool(s) are merging PGs:{RESET}")
    for pool_id, goal in left.items():
        print(f"{YELLOW}  {merge_progress(pools[pool_id], goal)}{RESET}")
    lead = "With --apply, coral runs" if is_dryrun else "Coral is running"
    print(f"{YELLOW}{lead} the merge(s) before balancing anything. A PG only merges into its parent (e.g. 5.ff "
          f"into 5.7f, going from 256 to 128 PGs) once both are active+clean on exactly the same OSDs and the "
          f"parent has no upmap items. So coral moves each PG that's about to merge onto its parent's OSDs ahead of "
          f"time, one shard at a time as backfill slots free up, and puts each parent back on its CRUSH placement, "
          f"removing its upmap items: every merge can then happen as soon as the mgr gets to it.{RESET}")
    if any(pools[pool_id].get('pg_num_target', pools[pool_id]['pg_num']) == pools[pool_id]['pg_num']
           for pool_id in left):
        print(f"{YELLOW}For --merge, coral lowers pg_num itself ('ceph osd pool set POOL pg_num N'), a stage at a "
              f"time, once the stage's PGs are in place.{RESET}")
    print(f"{YELLOW}Balancing starts once the merge is done.{RESET}")

def print_merge_holds(cluster_state, osd_dump, goals, logger, max_backfills=None):
    """Dry run while pools are merging: print this round's commands and where each merge stands."""
    osds = cluster_state['osds']
    def is_in(osd_id):
        return osds.get(osd_id, {}).get('in', 0) != 0
    left = merge_goals_left(osd_dump, goals)
    round_args = round_kwargs(osd_dump, {'pg_map': {}}, pool_failure_domains(cluster_state),
                              pool_rule_osds(cluster_state), max_backfills)
    started, progress = merge_round(None, osd_dump, cluster_state['pgs'], left, is_in, True, logger, round_args)
    pools = {pool['pool']: pool for pool in osd_dump['pools']}
    for pool_id, (stage, status) in progress.items():
        print(f"# {merge_progress(pools[pool_id], left[pool_id], stage, status)}")
    print(f"# With --apply, coral repeats this every {SPLIT_INTERVAL}s until the merges are done, then plans and "
          f"applies the balance.")

def splitting_pools(osd_dump):
    """{pool_id: pool} from osd dump for pools whose PG count is growing.

    The mgr raises pg_num toward pg_num_target, then pgp_num (pg_placement_num)
    toward its target in steps. Each pgp_num step sends child PGs to their own
    CRUSH placement, and the mgr takes the next step only while the cluster's
    misplaced ratio is below target_max_misplaced_ratio. Merges (targets below
    the current values) don't count: they need the PGs to move together.
    """
    pools = {}
    for pool in osd_dump['pools']:
        pg_num = pool['pg_num']
        pgp_num = pool.get('pg_placement_num', pg_num)
        if (pool.get('pg_num_target', pg_num) > pg_num
                or pool.get('pg_placement_num_target', pgp_num) > pgp_num):
            pools[pool['pool']] = pool
    return pools

def split_progress(pool):
    pg_num = pool['pg_num']
    pgp_num = pool.get('pg_placement_num', pg_num)
    return (f"pool '{pool['pool_name']}' ({pool['pool']}): pg_num {pg_num}/{pool.get('pg_num_target', pg_num)}, "
            f"pgp_num {pgp_num}/{pool.get('pg_placement_num_target', pgp_num)}")

def announce_splits(splitting, is_dryrun=True):
    """Tell the user (on stdout, even with --preview) how coral speeds up the splits."""
    print(f"{YELLOW}NOTE: {len(splitting)} pool(s) are splitting PGs:{RESET}")
    for pool in splitting.values():
        print(f"{YELLOW}  {split_progress(pool)}{RESET}")
    lead = "With --apply, coral speeds up" if is_dryrun else "Coral is speeding up"
    print(f"{YELLOW}{lead} the split(s) before balancing anything. The mgr raises pgp_num (which moves data "
          f"into the new PGs) a step at a time, and only while less than target_max_misplaced_ratio of the "
          f"cluster's data is misplaced, so normally every step waits for the last one's backfill to finish. "
          f"Instead, every {SPLIT_INTERVAL}s coral pins each remapped PG, in any pool, to the OSDs that hold "
          f"its data now (like upmap-remapped): nothing stays misplaced, and the mgr takes the next step "
          f"straight away. Once the split is done, coral balances the data, moving it to its final place one "
          f"shard at a time.{RESET}")

def pin_items(pg, is_replicated, is_in, bucket_of=None):
    """pg_upmap_items that make a remapped PG's up set match its acting set, or None.

    The data then stays where it is instead of backfilling. For a replicated
    pool only membership matters, so OSDs in both sets keep their up-set slot.
    """
    up, acting = pg['up'], pg['acting']
    if (up == acting or len(up) != len(acting) or CRUSH_ITEM_NONE in acting
            or 'active' not in pg['state'] or not all(is_in(o) for o in acting)):
        return None
    raw = unapply_upmap_items(up, pg['upmaps'], is_in)
    if bucket_of and failure_domain_conflicts(acting, bucket_of) > failure_domain_conflicts(raw, bucket_of):
        return None     # the mon would cancel every item of the PG
    targets = [align_replicas(up, acting), list(acting)] if is_replicated else [list(acting)]
    for target in targets:
        items = items_for_up(raw, target, is_in)
        if items is not None:
            if sorted(items) == sorted(pg['upmaps']):
                return None     # already pinned; waiting for the PG to re-peer
            return items
    return None

def pin_remapped_pgs(cluster, pgs, replicated_pools, is_in, is_dryrun, logger, failure_domains=None,
                     exclude_pools=()):
    """Pin every remapped PG, in every pool, where its data is now (see
    pin_items()). replicated_pools is the set of replicated pool ids. Returns
    how many were pinned.

    While a pool splits, the mgr raises pgp_num only while less than
    target_max_misplaced_ratio of the whole cluster's data is misplaced, so
    misplaced data in any pool holds the split back. Pools in exclude_pools
    (merging ones, whose PGs have to move to merge) are left alone.
    """
    failure_domains = failure_domains or {}
    pins = {}
    for pgid, pg in pgs.items():
        pool_id = int(pgid.split('.')[0])
        if pool_id in exclude_pools:
            continue
        bucket_map = failure_domains.get(pool_id)
        items = pin_items(pg, pool_id in replicated_pools, is_in,
                          bucket_map.get if bucket_map is not None else None)
        if items is not None:
            pins[pgid] = items
    return len(send_upmap_batch(cluster, pins, is_dryrun, logger))

def hold_in_place(cluster, interval, logger, failure_domains=None, sleep=time.sleep, max_backfills=None,
                  split_interval=None, merge_goals=None, osds=None, pool_osds=None, domain_goals=None):
    """Every interval seconds, while any PG is degraded or any pool is
    splitting or merging, hold data in place instead of balancing. Returns
    once none is true.

    While PGs are degraded, recovery comes first (recovery_pins()): every
    other remapped PG is pinned where its data is, and missing shards are
    rebuilt spread over as many OSDs as possible. Otherwise the splitting
    pools' remapped PGs are pinned (pin_remapped_pgs()), every remapped PG
    in the cluster, every split_interval seconds (default: SPLIT_INTERVAL,
    or interval if that's shorter), so the mgr can take each pgp_num step
    as soon as the last one's data is pinned. Like
    run_upmap_plan(), stops if the mgr balancer is turned on and retries
    rounds whose queries failed.

    When rebuilds are blocked because the only OSDs they can go to are full,
    and the pool's other OSDs have room (always the case once enough
    capacity is added), balancing steps that move a shard off those full OSDs
    go through too (relief_round()), and remapped PGs moving data off them
    aren't pinned. If only expansion helps, coral says so (describe_blockers()).
    max_backfills is --max-backfills, as for run_upmap_plan().

    Merging pools (pg_num target lowered, or merge_goals {pool_id: pg_num}
    from --merge) are driven by merge_round() in the same quick rounds as
    splits, and left out of the pinning. osds (cluster_state['osds']) gives
    the backfill limits for its steps, and pool_osds the temporary homes.

    Failure-domain changes (domain_goals, from parse_domain_goals()) move
    data in the same rounds (domain_round(), re-reading the cluster state
    every interval seconds for fullness), and switch each pool to its new
    rule (switch_rule()) once its PGs fit it. Nothing moves while
    norebalance or nobackfill is set.
    """
    if split_interval is None:
        split_interval = min(interval, SPLIT_INTERVAL)
    round_no = 0
    failed = 0
    chosen = {}         # rebuild targets picked so far, kept while they're valid
    domain_chosen = {}  # pre-move destinations for failure-domain changes
    domain_state, domain_state_round = None, 0
    failure_domains = dict(failure_domains or {})
    relief = {'osds': set(), 'plan': None, 'fingerprint': None}
    blockers = []       # the last messages shown
    while True:
        round_no += 1
        try:
            osd_dump = get_osd_dump(cluster)
            splitting = splitting_pools(osd_dump)
            merging = merge_goals_left(osd_dump, merge_goals)
            changing = domain_goals_left(osd_dump, domain_goals)
            pgs = get_pg_states(cluster, logger, osd_dump)
            degraded = degraded_pgs(pgs)
            if not splitting and not degraded and not merging and not changing:
                logger.info("No PG is degraded and no pool is splitting, merging or changing failure domain; "
                            "planning the balance")
                return
            check_balancer_off(cluster)
            if degraded:
                cluster_state = get_cluster_state(cluster, logger, osd_dump)
                calculate_usage(cluster_state, logger)
                degraded = degraded_pgs(cluster_state['pgs'])
                pins, report = recovery_pins(cluster_state, chosen, relief['osds'])
                sent = len(send_upmap_batch(cluster, pins, False, logger))
                logger.info(f"Recovery round {round_no}: {len(degraded)} PG(s) degraded; set {sent} PG(s)' "
                            f"upmap items; {describe_rebuilds(report['targets'])}."
                            f"{describe_waiting_shards(report['waiting'])}")
                lines = describe_blockers(report, cluster_state)
                if lines != blockers:
                    if lines:
                        announce_blockers(report, cluster_state)
                    else:
                        print(f"{YELLOW}NOTE: the blocked rebuilds have somewhere to go now.{RESET}")
                    for line in lines:
                        logger.warning(line)
                    blockers = lines
                if report['relief'] and report['blocking']:
                    relief['osds'] |= report['blocking']
                    started = relief_round(cluster, osd_dump, cluster_state, report, relief, logger, max_backfills)
                    logger.info(f"Recovery round {round_no}: started {started} balancing step(s) off the "
                                f"{len(report['blocking'])} full OSD(s) blocking rebuilds")
                failed = 0
                sleep(interval)
                continue
            in_osds = {o['osd'] for o in osd_dump['osds'] if o['in']}
            replicated = {p['pool'] for p in osd_dump['pools'] if p.get('type') == 1}
            pinned = pin_remapped_pgs(cluster, pgs, replicated, in_osds.__contains__, False, logger,
                                      failure_domains, exclude_pools=set(merging) | set(changing))
            if splitting:
                logger.info(f"Split round {round_no}: pinned {pinned} remapped PG(s) in place; "
                            + "; ".join(split_progress(pool) for pool in splitting.values()))
            if merging:
                limits = get_backfill_limits(cluster, osd_dump, osds, max_backfills) if osds is not None else None
                round_args = round_kwargs(osd_dump, {'pg_map': {}}, failure_domains, pool_osds, limits)
                started, progress = merge_round(cluster, osd_dump, pgs, merging, in_osds.__contains__, False,
                                                logger, round_args)
                pools = {pool['pool']: pool for pool in osd_dump['pools']}
                logger.info(f"Merge round {round_no}: started {started} single-shard change(s), pinned "
                            f"{pinned} other remapped PG(s); " + "; ".join(
                                merge_progress(pools[pool_id], merging[pool_id], *progress[pool_id])
                                for pool_id in progress))
            if changing:
                blocking = osd_flags(osd_dump) & BACKFILL_BLOCKING_FLAGS
                if blocking:
                    logger.warning(f"Failure-domain round {round_no}: {', '.join(sorted(blocking))} set; not moving "
                                   f"anything until it's unset")
                else:
                    if domain_state is None or round_no - domain_state_round >= max(1, interval // split_interval):
                        domain_state, domain_state_round = get_cluster_state(cluster, logger, osd_dump), round_no
                    limits = get_backfill_limits(cluster, osd_dump, osds, max_backfills) if osds is not None else None
                    round_args = round_kwargs(osd_dump, {'pg_map': {}}, failure_domains, pool_osds, limits)
                    started, progress, ready, _ = domain_round(cluster, osd_dump, pgs, changing, domain_state,
                                                               domain_chosen, in_osds.__contains__, False, logger,
                                                               round_args)
                    logger.info(f"Failure-domain round {round_no}: started {started} single-shard change(s); " +
                                "; ".join(f"pool '{changing[p]['pool']}': {s['ready']} of {s['pgs']} PG(s) in place"
                                          + (f", {s['stuck']} stuck" if s['stuck'] else "")
                                          for p, s in progress.items()))
                    for pool_id in ready:
                        target = changing[pool_id]
                        print(f"{YELLOW}NOTE: every PG of pool '{target['pool']}' fits failure domain {target['type']} now; "
                              f"switching the pool to rule '{target['rule_name']}'{RESET}")
                        new_b = switch_rule(cluster, pool_id, target, logger, sleep=sleep)
                        target['done'] = True
                        if new_b is not None:
                            failure_domains[pool_id] = {o: new_b(o) for o in target['valid_osds']}
                        domain_state = None
            failed = 0
            sleep(split_interval)
            continue
        except CephCommandError as e:
            failed += 1
            if failed >= MAX_FAILED_ROUNDS:
                raise
            logger.warning(f"Hold round {round_no}: {e}; trying again next round ({failed}/{MAX_FAILED_ROUNDS})")
        sleep(interval)

def relief_round(cluster, osd_dump, cluster_state, report, relief, logger, max_backfills=None):
    """Send the balancing steps that take data off the OSDs blocking rebuilds.

    Plans the balance (plan_upmaps()) when there's no plan yet or the OSD map
    changed (e.g. OSDs were added), keeps the plan entries that move a shard
    off a blocking OSD and onto none (relief_plan_entries()), and starts them
    with apply_upmap_round(): one shard per PG, only where a backfill slot is
    free, off the fullest OSDs first. Returns how many steps started.
    """
    fingerprint = plan_fingerprint(osd_dump)
    if relief['plan'] is None or relief['fingerprint'] != fingerprint:
        logger.info("Planning the balance, to take data off the full OSDs blocking rebuilds")
        relief['plan'], relief['fingerprint'] = plan_upmaps(cluster_state, logger)
    pgs = {pgid: {**pg, 'up': pg.get('original_up', pg['up']), 'upmaps': pg.get('original_upmaps', pg['upmaps'])}
           for pgid, pg in cluster_state['pgs'].items()}
    wanted = relief_plan_entries(relief['plan'], pgs, report)
    if not wanted:
        return 0
    osds = cluster_state['osds']
    def is_in(osd_id):
        return osds.get(osd_id, {}).get('in', 0) != 0
    pg_dump = {'pg_map': {'osd_stats': [{'osd': o, 'kb': osd['size'] // 1024, 'kb_used': osd['used'] // 1024}
                                        for o, osd in osds.items() if osd.get('size') and 'used' in osd]}}
    limits = get_backfill_limits(cluster, osd_dump, osds, max_backfills)
    started, _ = apply_upmap_round(cluster, wanted, pgs, is_in, False, logger,
                                   **round_kwargs(osd_dump, pg_dump, pool_failure_domains(cluster_state),
                                                  pool_rule_osds(cluster_state), limits))
    return started

def print_recovery_pins(pins, report, logger):
    """Dry run while PGs are degraded: print the pins coral would set now."""
    for pgid, items in pins.items():
        send_upmap_items(None, pgid, items, True, logger)
    print(f"# {len(pins)} PG(s) to pin or redirect for recovery; {describe_rebuilds(report['targets'])}."
          f"{describe_waiting_shards(report['waiting'])} With --apply, coral repeats this every round until no "
          f"PG is degraded, then plans and applies the balance.")

def print_split_holds(cluster_state, splitting, logger, exclude_pools=()):
    """Dry run while pools are splitting: print the pins coral would set now."""
    osds = cluster_state['osds']
    def is_in(osd_id):
        return osds.get(osd_id, {}).get('in', 0) != 0
    replicated = {pool_id for pool_id, pool in cluster_state['pools'].items() if pool['type'] == 'replica'}
    pinned = pin_remapped_pgs(None, cluster_state['pgs'], replicated, is_in, True, logger,
                              pool_failure_domains(cluster_state), exclude_pools)
    print(f"# {pinned} remapped PG(s) to pin in place while the split runs. With --apply, coral repeats this "
          f"every {SPLIT_INTERVAL}s until no pool is splitting, then plans and applies the balance.")

def print_upmap_plan(cluster_state, plan, interval, logger, max_backfills=None, fill_limit=None):
    """Dry run: print the first round of commands and summarize the rest.
    max_backfills is {osd: backfill limit} and fill_limit --max-fill, as for
    apply_upmap_round()."""
    osds = cluster_state['osds']
    def is_in(osd_id):
        return osds.get(osd_id, {}).get('in', 0) != 0
    utilization = {o: osd['used'] / osd['size'] for o, osd in osds.items() if osd.get('size') and 'used' in osd}
    pgs = {
        pgid: {**pg, 'up': pg.get('original_up', pg['up']), 'upmaps': pg.get('original_upmaps', pg['upmaps'])}
        for pgid, pg in cluster_state['pgs'].items()
    }
    started, remaining = apply_upmap_round(None, plan, pgs, is_in, True, logger,
                                           utilization=utilization,
                                           nearfull_ratio=cluster_state.get('nearfull_ratio'),
                                           failure_domains=pool_failure_domains(cluster_state),
                                           spare_osds={pool_id: [o for o in osd_ids if osds.get(o, {}).get('up')
                                                                 and is_in(o)]
                                                       for pool_id, osd_ids in pool_rule_osds(cluster_state).items()},
                                           max_backfills=max_backfills,
                                           osd_sizes={o: osd['size'] for o, osd in osds.items() if osd.get('size')},
                                           shard_divisor={pool_id: pool.get('k', 1) if pool['type'] == 'erasure' else 1
                                                          for pool_id, pool in cluster_state['pools'].items()},
                                           fill_limit=fill_limit,
                                           erasure_pools={pool_id for pool_id, pool in cluster_state['pools'].items()
                                                          if pool['type'] == 'erasure'})
    def moves(targets):
        return sum(sum(1 for a, b in zip(pgs[pgid]['up'], target_up) if a != b)
                   for pgid, target_up in targets.items() if pgid in pgs)
    shard_moves = moves(plan)
    balance = getattr(plan, 'balance', None)
    balance_moves = moves(balance) if balance is not None else shard_moves
    split = (f": {balance_moves} to balance, {shard_moves - balance_moves} to clean up old upmaps"
             if shard_moves != balance_moves else "")
    print(f"# {remaining} PG(s) to change ({shard_moves} shard move(s) in total{split}); "
          f"the {started} command(s) above are the first round.")
    if remaining:
        print(f"# With --apply, coral starts each PG's next single-shard change once it's "
              f"active+clean again, checking every {interval:g}s. While any planned move "
              f"off a nearfull OSD remains, only those start. Otherwise moves for the OSDs "
              f"furthest from where they'll end up get the free backfill slots first.")
        if shard_moves != balance_moves:
            print("# Balancing goes first. Cleanup moves shards back where CRUSH puts them so old "
                  "upmap items can go; it only starts on OSDs with no balancing left to do.")
        if max_backfills is not None:
            print(f"# A change starts only when its backfill can start right away, counting the backfill "
                  f"and recovery already running or queued. Backfills per OSD (osd_max_backfills): "
                  f"{describe_backfill_limits(max_backfills)}.")
        limit_ratio = fill_limit if fill_limit is not None else cluster_state.get('nearfull_ratio')
        if limit_ratio is not None:
            print(f"# A change that would take an OSD past {limit_ratio:.0%} full (counting the backfills on their "
                  f"way to it) waits until data has moved off it, unless the OSD ends up fuller than that "
                  f"once balanced (--max-fill).")

# --watch: seconds between frames by default, and between full reloads (PG and OSD sizes)
WATCH_INTERVAL = 10
WATCH_FULL_REFRESH = 300
# OSD flags every modern cluster has; the watch header leaves them out
ROUTINE_FLAGS = {'sortbitwise', 'recovery_deletes', 'purged_snapdirs', 'pglog_hardlimit'}
ANSI = re.compile(r'\x1b\[[0-9;?]*[A-Za-z]')

def pg_stat_summary(cluster):
    """Misplaced/degraded ratios and recovery rates from 'pg stat' (small),
    or {} if it isn't available; only the keys this release reports."""
    try:
        reply = mon_json(cluster, 'pg stat')
    except CephCommandError:
        return {}
    summary = reply.get('pg_summary', reply) if isinstance(reply, dict) else {}
    keys = ('misplaced_ratio', 'degraded_ratio', 'recovering_bytes_per_sec', 'recovering_objects_per_sec')
    return {k: summary[k] for k in keys if isinstance(summary.get(k), (int, float))}

class WatchSource:
    """Cluster state for --watch, refreshed cheaply.

    The first refresh loads everything (get_cluster_state()). After that,
    each refresh reads only the osd dump and 'pg dump pgs_brief' (states and
    up/acting sets) and reuses the PG sizes from the last full load, which
    happens again when the CRUSH map, the OSD set or a pool's
    pg_num/size/rule changes, when a PG appears that it hasn't sized, and
    every WATCH_FULL_REFRESH seconds.
    """

    def __init__(self, cluster, logger, clock=time.monotonic):
        self.cluster, self.logger, self.clock = cluster, logger, clock
        self.state = None
        self.sizes = {}
        self.signature = None
        self.loaded_at = None

    @staticmethod
    def _signature(osd_dump):
        return (osd_dump.get('crush_version'), tuple(sorted(o['osd'] for o in osd_dump['osds'])),
                tuple(sorted((p['pool'], p['pg_num'], p['size'], p['crush_rule']) for p in osd_dump['pools'])))

    def refresh(self):
        """Returns (cluster_state with usage calculated, osd_dump, whether it was a full load)."""
        osd_dump = get_osd_dump(self.cluster)
        full = (self.state is None or self._signature(osd_dump) != self.signature
                or self.clock() - self.loaded_at >= WATCH_FULL_REFRESH)
        if not full:
            pgs = get_pg_states(self.cluster, self.logger, osd_dump)
            full = bool(set(pgs) - set(self.sizes))
        if full:
            state = get_cluster_state(self.cluster, self.logger, osd_dump)
            self.sizes = {pgid: pg['num_bytes'] for pgid, pg in state['pgs'].items()}
            self.signature, self.loaded_at = self._signature(osd_dump), self.clock()
        else:
            state = self.state
            for pgid, pg in pgs.items():
                pg['num_bytes'] = pg['num_bytes'] or self.sizes.get(pgid, 0)
            state['pgs'] = pgs
            for o in osd_dump['osds']:
                if o['osd'] in state['osds']:
                    state['osds'][o['osd']].update(up=o['up'], **{'in': o['in']})
        calculate_usage(state, self.logger)
        self.state = state
        return state, osd_dump, full

def clip(line, cols):
    """line cut to cols visible characters, keeping its color codes (and a reset if it was cut)."""
    if len(ANSI.sub('', line)) <= cols:
        return line
    out, visible, pos = [], 0, 0
    for match in ANSI.finditer(line):
        text = line[pos:match.start()]
        take = text[:max(0, cols - visible)]
        out.append(take)
        visible += len(take)
        out.append(match.group())
        pos = match.end()
    out.append(line[pos:][:max(0, cols - visible)])
    return ''.join(out) + RESET

def bytes_to_land(cluster_state):
    """Data still on its way to OSDs: what the up sets add over the acting sets."""
    return sum(max(0, osd['future_usage'] - osd['current_usage']) for osd in cluster_state['osds'].values())

def format_duration(seconds):
    seconds = int(seconds)
    if seconds >= 86400:
        return f"{seconds // 86400}d{seconds % 86400 // 3600}h"
    if seconds >= 3600:
        return f"{seconds // 3600}h{seconds % 3600 // 60:02d}m"
    return f"{seconds // 60}m{seconds % 60:02d}s"

def watch_header(state, osd_dump, pg_stat, history, clock_text, interval, error=None):
    """The --watch summary lines: time, PG states, progress, splits/merges, per-class spread."""
    flags = sorted(osd_flags(osd_dump) - ROUTINE_FLAGS)
    lines = [f"coral --watch   {clock_text}   epoch {osd_dump.get('epoch', '?')}   every {interval:g}s"
             + (f"   {RED}flags: {','.join(flags)}{RESET}" if flags else "")]
    counts = Counter()
    for pg in state['pgs'].values():
        st = set(pg['state'])
        counts['active+clean'] += {'active', 'clean'} <= st
        for name in ('remapped', 'backfilling', 'backfill_wait', 'recovering', 'recovery_wait'):
            counts[name] += name in st
        counts['degraded'] += bool(st & {'degraded', 'undersized'})
        counts['toofull'] += bool(st & {'backfill_toofull', 'recovery_toofull'})
        counts['inactive'] += 'active' not in st
    parts = [f"{counts['active+clean']} active+clean"] + [
        f"{counts[name]} {name}" for name in ('remapped', 'backfilling', 'backfill_wait', 'recovering',
                                              'recovery_wait', 'degraded', 'toofull', 'inactive') if counts[name]]
    lines.append(f"PGs {len(state['pgs'])}: " + ", ".join(parts))
    left = bytes_to_land(state)
    moving = f"Moving: {format_bytes(left)} still to land"
    recent = [(t, b) for t, b in history if t >= history[-1][0] - 600] if history else []
    if len(recent) >= 2 and recent[-1][0] > recent[0][0]:
        rate = (recent[0][1] - recent[-1][1]) / (recent[-1][0] - recent[0][0])
        if rate > 0:
            moving += f", {format_bytes(rate)}/s, ETA {format_duration(left / rate)}"
    if 'misplaced_ratio' in pg_stat:
        moving += f"; {pg_stat['misplaced_ratio']:.2%} misplaced"
    if pg_stat.get('degraded_ratio'):
        moving += f", {pg_stat['degraded_ratio']:.2%} degraded"
    if pg_stat.get('recovering_bytes_per_sec'):
        moving += f", recovering {format_bytes(pg_stat['recovering_bytes_per_sec'])}/s"
    lines.append(moving)
    for pool in splitting_pools(osd_dump).values():
        lines.append(f"Splitting {split_progress(pool)}")
    for pool in merging_pools(osd_dump).values():
        lines.append(f"Merging {merge_progress(pool, pool['pg_num_target'])}")
    by_class = defaultdict(list)
    for osd in state['osds'].values():
        if osd.get('size') and osd.get('in'):
            by_class[osd.get('device_class') or '-'].append(
                (100 * osd['current_usage'] / osd['size'], 100 * osd['future_usage'] / osd['size']))
    for cls, usage in sorted(by_class.items()):
        now, after = [u[0] for u in usage], [u[1] for u in usage]
        def spread(values):
            mean = sum(values) / len(values)
            sd = (sum((v - mean) ** 2 for v in values) / len(values)) ** 0.5
            return f"{min(values):.1f}-{max(values):.1f}% (sd {sd:.1f})"
        lines.append(f"{cls}: {len(usage)} OSDs   now {spread(now)}   after {spread(after)}")
    if error:
        lines.append(f"{RED}ERROR: {error} (showing the last good data; retrying){RESET}")
    return lines

def watch_compact_table(state, osd_ids):
    """A narrow table of osd_ids: OSD, class, size, usage now and after, change, PGs."""
    osds = state['osds']
    rows = []
    for o in osd_ids:
        osd = osds[o]
        now = 100 * osd['current_usage'] / osd['size'] if osd.get('size') else 0.0
        after = 100 * osd['future_usage'] / osd['size'] if osd.get('size') else 0.0
        rows.append((str(o), osd.get('device_class') or '-', format_bytes(osd.get('size', 0)), now, after,
                     f"{after - now:+.1f}%", f"{osd['current_pgs']}->{osd['future_pgs']}"))
    heads = ('OSD', 'Class', 'Size', 'Now', 'After', 'Change', 'PGs')
    texts = [(r[0], r[1], r[2], f"{r[3]:.1f}%", f"{r[4]:.1f}%", r[5], r[6]) for r in rows]
    widths = [max([len(h)] + [len(t[i]) for t in texts]) for i, h in enumerate(heads)]
    lines = ['  '.join(h.rjust(w) if i != 1 else h.ljust(w) for i, (h, w) in enumerate(zip(heads, widths))),
             '  '.join('-' * w for w in widths)]
    for r, t in zip(rows, texts):
        cells = [t[0].rjust(widths[0]), t[1].ljust(widths[1]), t[2].rjust(widths[2]),
                 f"{pct_color(r[3])}{t[3].rjust(widths[3])}{RESET}", f"{pct_color(r[4])}{t[4].rjust(widths[4])}{RESET}",
                 t[5].rjust(widths[5]), t[6].rjust(widths[6])]
        lines.append('  '.join(cells))
    return lines

def watch_frame(state, osd_dump, pg_stat, history, clock_text, interval, cols, rows, error=None):
    """One --watch screen, at most rows lines: the header, then the full
    usage table if it fits, or else the fullest OSDs and those changing
    most, as many as fit (watch_compact_table())."""
    lines = watch_header(state, osd_dump, pg_stat, history, clock_text, interval, error) + ['']
    space = max(0, rows - len(lines))
    table = []
    if len(state['osds']) + 4 <= space:     # borders and header around one row per OSD
        display_usage(state, emit=table.append)
    if table and len(table) <= space and max(len(ANSI.sub('', line)) for line in table) <= cols:
        return [clip(line, cols) for line in lines + table]
    osds = state['osds']
    def pct(o, key):
        return 100 * osds[o][key] / osds[o]['size']
    sized = [o for o in osds if osds[o].get('size')]
    room = max(0, space - 3)        # table header, rule, footer
    if room >= len(sized):
        chosen = sorted(sized)
    else:
        fullest = sorted(sized, key=lambda o: (-max(pct(o, 'current_usage'), pct(o, 'future_usage')), o))
        chosen = fullest[:max(1, room // 3)] if room else []
        taken = set(chosen)
        changing = sorted((o for o in sized if o not in taken
                           and abs(pct(o, 'future_usage') - pct(o, 'current_usage')) >= 0.05),
                          key=lambda o: (-abs(pct(o, 'future_usage') - pct(o, 'current_usage')), o))
        chosen += changing[:room - len(chosen)]
        taken = set(chosen)
        chosen += [o for o in fullest if o not in taken][:room - len(chosen)]     # then more of the fullest
    lines += watch_compact_table(state, chosen)
    hidden = len(osds) - len(chosen)
    if hidden:
        lines.append(f"{hidden} more OSD(s) not shown (a taller window shows more)")
    return [clip(line, cols) for line in lines[:rows]]

def run_watch(cluster, args, logger, sleep=time.sleep, clock=time.monotonic, out=None,
              terminal_size=shutil.get_terminal_size, max_frames=None):
    """--watch: redraw the --preview view every args.watch seconds until Ctrl-C.

    Read-only. On a terminal it uses the alternate screen and redraws in
    place; otherwise frames are printed one after another. The interval
    stretches to twice the time a refresh took, so a big cluster isn't
    queried non-stop. A failed refresh keeps the last good frame with an error.
    """
    for flag in ('apply', 'split', 'merge', 'failure_domain', 'crush_rule'):
        if getattr(args, flag, None):
            raise PreflightError(f"--watch only shows the cluster; it can't be combined with "
                                 f"--{flag.replace('_', '-')}")
    out = out or sys.stdout
    tty = out.isatty()
    source = WatchSource(cluster, logger, clock)
    history = []
    state = osd_dump = None
    frames = 0
    if tty:
        out.write('\033[?1049h\033[?25l')
    try:
        while True:
            started = clock()
            error = None
            try:
                state, osd_dump, _ = source.refresh()
                pg_stat = pg_stat_summary(cluster)
                history.append((clock(), bytes_to_land(state)))
                history = [(t, b) for t, b in history if t >= history[-1][0] - 600]
            except CephCommandError as e:
                error = str(e)
                if state is None:
                    raise
            interval = max(args.watch, 2 * (clock() - started))
            cols, rows = terminal_size()
            lines = watch_frame(state, osd_dump, pg_stat, history, time.strftime('%H:%M:%S'), interval,
                                cols, rows if tty else 10 ** 6, error)
            if tty:
                out.write('\033[H\033[2J' + '\n'.join(lines))
            else:
                out.write('\n'.join(line.translate(ASCII_BORDERS) for line in lines) + '\n\n')
            out.flush()
            frames += 1
            if max_frames is not None and frames >= max_frames:
                return
            sleep(interval)
    except KeyboardInterrupt:
        pass
    finally:
        if tty:
            out.write('\033[?25h\033[?1049l')
            out.flush()

def pct_color(pct):
    """Color for a utilization percentage in the usage tables."""
    if pct > 100: return L_RED
    if pct > 90:  return RED
    if pct > 80:  return YELLOW
    if pct > 0:   return GREEN
    return BLUE

def display_usage(cluster_state, osd_ids=None, emit=None):
    """The OSD usage table. osd_ids picks and orders the rows (default:
    every OSD); emit(line) prints each line (default: emit())."""
    osds = cluster_state['osds']
    emit = emit or print_table_line
    if osd_ids is None:
        osd_ids = list(osds)
    if not osd_ids:
        return

    # Pre-format every value as a plain string so we can size columns from the
    # actual rendered widths rather than guessing.
    rows = []
    for osd_id in osd_ids:
        osd = osds[osd_id]
        size_gb = osd['size'] / 1024**3
        cur_gb = osd['current_usage'] / 1024**3
        fut_gb = osd['future_usage'] / 1024**3
        cur_pgs = osd['current_pgs']
        fut_pgs = osd['future_pgs']
        cur_pct = 100 * cur_gb / size_gb if size_gb else 0.0
        fut_pct = 100 * fut_gb / size_gb if size_gb else 0.0
        rows.append({
            'osd_id':      str(osd_id),
            'class':       osd['device_class'],
            'weight':      f"{osd['crush_weight']:.5f}",
            'size':        f"{size_gb:.1f} GiB",
            'cur_gb':      f"{cur_gb:.1f} GiB",
            'cur_pct':     f"{cur_pct:.1f}%",
            'cur_pct_val': cur_pct,
            'cur_pgs':     f"{cur_pgs} PGs",
            'fut_gb':      f"{fut_gb:.1f} GiB",
            'fut_pct':     f"{fut_pct:.1f}%",
            'fut_pct_val': fut_pct,
            'fut_pgs':     f"{fut_pgs} PGs",
            'chg_gb':      f"{fut_gb - cur_gb:+.1f} GiB",
            'chg_pct':     f"{fut_pct - cur_pct:+.1f}%",
            'chg_pgs':     f"{fut_pgs - cur_pgs:+d} PGs",
        })

    def col_width(key, header):
        return max(len(header), max(len(r[key]) for r in rows))

    w_osd = col_width('osd_id', 'OSD')
    w_cls = col_width('class',  'Class')
    w_wt  = col_width('weight', 'Weight')
    w_sz  = col_width('size',   'Size')

    # Sub-widths inside each grouped column
    w_cur_gb  = max(len(r['cur_gb'])  for r in rows)
    w_cur_pct = max(len(r['cur_pct']) for r in rows)
    w_cur_pgs = max(len(r['cur_pgs']) for r in rows)
    w_fut_gb  = max(len(r['fut_gb'])  for r in rows)
    w_fut_pct = max(len(r['fut_pct']) for r in rows)
    w_fut_pgs = max(len(r['fut_pgs']) for r in rows)
    w_chg_gb  = max(len(r['chg_gb'])  for r in rows)
    w_chg_pct = max(len(r['chg_pct']) for r in rows)
    w_chg_pgs = max(len(r['chg_pgs']) for r in rows)

    SUB_SEP = '  '  # two spaces between sub-fields within a group
    w_cur = max(w_cur_gb + len(SUB_SEP) + w_cur_pct + len(SUB_SEP) + w_cur_pgs, len('Current Usage'))
    w_fut = max(w_fut_gb + len(SUB_SEP) + w_fut_pct + len(SUB_SEP) + w_fut_pgs, len('Future Usage'))
    w_chg = max(w_chg_gb + len(SUB_SEP) + w_chg_pct + len(SUB_SEP) + w_chg_pgs, len('Change'))

    col_widths = [w_osd, w_cls, w_wt, w_sz, w_cur, w_fut, w_chg]

    def border(left, mid, right):
        return left + mid.join('─' * (cw + 2) for cw in col_widths) + right

    def cell(text, width, align='right'):
        if align == 'left':
            content = text.ljust(width)
        elif align == 'center':
            content = text.center(width)
        else:
            content = text.rjust(width)
        return ' ' + content + ' '

    def grouped_section(parts, group_width):
        # parts: list of (text, width, color-or-None). Returns a string whose
        # visible width is exactly group_width, with ANSI codes injected around
        # any colored part. Right-aligned within the group cell.
        rendered = []
        visible = 0
        for i, (text, width, color) in enumerate(parts):
            if i:
                rendered.append(SUB_SEP)
                visible += len(SUB_SEP)
            padded = text.rjust(width)
            rendered.append(f"{color}{padded}{RESET}" if color else padded)
            visible += width
        pad = max(0, group_width - visible)
        return ' ' * pad + ''.join(rendered)

    emit(border('┌', '┬', '┐'))
    header = '│' + '│'.join([
        cell('OSD',           w_osd),
        cell('Class',         w_cls, 'left'),
        cell('Weight',        w_wt),
        cell('Size',          w_sz),
        cell('Current Usage', w_cur, 'center'),
        cell('Future Usage',  w_fut, 'center'),
        cell('Change',        w_chg, 'center'),
    ]) + '│'
    emit(header)
    emit(border('├', '┼', '┤'))

    for r in rows:
        cur_section = grouped_section([
            (r['cur_gb'],  w_cur_gb,  None),
            (r['cur_pct'], w_cur_pct, pct_color(r['cur_pct_val'])),
            (r['cur_pgs'], w_cur_pgs, None),
        ], w_cur)
        fut_section = grouped_section([
            (r['fut_gb'],  w_fut_gb,  None),
            (r['fut_pct'], w_fut_pct, pct_color(r['fut_pct_val'])),
            (r['fut_pgs'], w_fut_pgs, None),
        ], w_fut)
        chg_section = grouped_section([
            (r['chg_gb'],  w_chg_gb,  None),
            (r['chg_pct'], w_chg_pct, None),
            (r['chg_pgs'], w_chg_pgs, None),
        ], w_chg)

        line = '│' + '│'.join([
            cell(r['osd_id'], w_osd),
            cell(r['class'],  w_cls, 'left'),
            cell(r['weight'], w_wt),
            cell(r['size'],   w_sz),
            ' ' + cur_section + ' ',
            ' ' + fut_section + ' ',
            ' ' + chg_section + ' ',
        ]) + '│'
        emit(line)

    emit(border('└', '┴', '┘'))

def display_pgs_by_pool(cluster_state):
    # For each OSD, print a small table showing the future PG count, target
    # floor/ceil, and status (OVER/UNDER/OK) per pool. Pools where the OSD
    # has neither a target entry nor any future PGs are skipped.
    def _pool_name(pool_id):
        return cluster_state['pools'].get(pool_id, {}).get('name', f"pool_{pool_id}")

    # Build per-OSD row sets first so we can size every table uniformly.
    sections = []
    for osd_id in cluster_state['osds']:
        osd = cluster_state['osds'][osd_id]
        target_by_pool = osd.get('target_pgs_by_pool', {})
        future_by_pool = osd.get('future_pgs_by_pool', {})
        pool_ids = sorted(set(target_by_pool) | set(future_by_pool))
        if not pool_ids:
            continue
        rows = []
        for pool_id in pool_ids:
            future_pgs = future_by_pool.get(pool_id, 0)
            floor, ceil = target_by_pool.get(pool_id, (0, 0))
            if future_pgs > ceil:
                status, status_color = 'OVER', RED
            elif future_pgs < floor:
                status, status_color = 'UNDER', YELLOW
            else:
                status, status_color = 'OK', GREEN
            rows.append({
                'pool':       _pool_name(pool_id),
                'future_pgs': str(future_pgs),
                'floor':      str(floor),
                'ceil':       str(ceil),
                'status':     status,
                'color':      status_color,
            })
        sections.append((osd_id, rows))

    if not sections:
        return

    # Pool column sizes to the longest pool name across every OSD; the numeric
    # columns size to whichever value is widest. Keeps tables aligned across
    # OSDs even when one has long names like default.rgw.buckets.index.
    all_rows = [r for _, rows in sections for r in rows]
    w_pool   = max([len('Pool')]       + [len(r['pool'])       for r in all_rows])
    w_future = max([len('Future PGs')] + [len(r['future_pgs']) for r in all_rows])
    w_floor  = max([len('Floor')]      + [len(r['floor'])      for r in all_rows])
    w_ceil   = max([len('Ceil')]       + [len(r['ceil'])       for r in all_rows])
    w_status = max([len('Status')]     + [len(r['status'])     for r in all_rows])

    col_widths = [w_pool, w_future, w_floor, w_ceil, w_status]

    def border(left, mid, right):
        return left + mid.join('─' * (cw + 2) for cw in col_widths) + right

    def cell(text, width, align='right'):
        if align == 'left':
            content = text.ljust(width)
        elif align == 'center':
            content = text.center(width)
        else:
            content = text.rjust(width)
        return ' ' + content + ' '

    def colored_cell(text, width, color, align='center'):
        # Pad first so visible width matches the column, then wrap with ANSI.
        if align == 'left':
            padded = text.ljust(width)
        elif align == 'right':
            padded = text.rjust(width)
        else:
            padded = text.center(width)
        return ' ' + color + padded + RESET + ' '

    top    = border('┌', '┬', '┐')
    middle = border('├', '┼', '┤')
    bottom = border('└', '┴', '┘')
    header = '│' + '│'.join([
        cell('Pool',       w_pool, 'left'),
        cell('Future PGs', w_future),
        cell('Floor',      w_floor),
        cell('Ceil',       w_ceil),
        cell('Status',     w_status, 'center'),
    ]) + '│'

    for i, (osd_id, rows) in enumerate(sections):
        if i:
            print_table_line()
        print_table_line(f"{CYAN}osd.{osd_id}{RESET}")
        print_table_line(top)
        print_table_line(header)
        print_table_line(middle)
        for r in rows:
            line = '│' + '│'.join([
                cell(r['pool'],       w_pool, 'left'),
                cell(r['future_pgs'], w_future),
                cell(r['floor'],      w_floor),
                cell(r['ceil'],       w_ceil),
                colored_cell(r['status'], w_status, r['color'], 'center'),
            ]) + '│'
            print_table_line(line)
        print_table_line(bottom)

if __name__ == '__main__':
    main()
