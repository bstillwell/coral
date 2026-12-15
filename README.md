# Coral

Coral (Clyso Optimized RebALancer) is a Ceph cluster rebalancing tool. It analyzes current and future PG placement, compares each OSD's projected PG count against its per-pool target range, and adds pg_upmap_items that move PGs from over-target OSDs to under-target ones — honoring each pool's CRUSH rule and failure-domain constraints.

## Requirements

- Python 3
- `rados` Python bindings (part of the Ceph client libraries)
- Access to a Ceph cluster via `/etc/ceph/ceph.conf`

## Usage

```
./coral.py [--preview | --watch [SECONDS]] [--apply [--interval SECONDS]] [--max-backfills N] [--split POOL:PG_NUM] [--merge POOL:PG_NUM]
           [--failure-domain POOL:TYPE] [--crush-rule POOL:RULE] [--preview-pgs]
```

| Flag | Behavior |
|------|----------|
| _(none)_ | Default: dry-run. Connect to the cluster, compute the changes, print the first round of `ceph osd pg-upmap-items` / `ceph osd rm-pg-upmap-items` commands that `--apply` would send, and summarize how many PGs and shard moves remain. Logs to `/var/log/ceph/coral.log`. |
| `--apply` | Push the changes to the cluster one shard per PG at a time. Every `--interval` seconds, each PG that is active+clean and not yet at its target gets its next single-shard change, if its backfill can start right away (see below). Runs until every PG is at its target; re-plans if OSDs, weights, pools or the CRUSH map change; Ctrl-C stops it between rounds. If PGs are degraded, first puts their recovery ahead of balancing until they've recovered; if a pool is splitting PGs, first holds its data in place until the split finishes (see below). |
| `--interval` | Seconds between rounds with `--apply` (default 60). |
| `--max-backfills` | Backfills each OSD takes part in at once, instead of each OSD's `osd_max_backfills` from the cluster's configuration database. |
| `--max-fill RATIO` | Keep OSDs below RATIO full (e.g. `0.90` or `90%`) while the balance runs, instead of the cluster's `nearfull_ratio` (see **Full OSDs** below). |
| `--preview` | Show current and future OSD usage based on existing PG up/acting sets only — no rebalancing computation, no cluster writes, no log file writes. |
| `--split POOL:PG_NUM` | Split POOL (name or id) up to PG_NUM PGs: coral raises `pg_num` and speeds the split up (see **PG splits** below), then balances the smaller PGs. Can be given more than once. Refuses a pool whose PG autoscaler is on, whose `pg_num_max` is lower, that's merging, or whose OSDs would end up averaging more than `mon_max_pg_per_osd` PG shards (counting every `--split` together); warns if PG_NUM isn't a power of two. |
| `--merge POOL:PG_NUM` | Merge POOL (name or id) down to PG_NUM PGs: coral moves the data into place, lowers `pg_num` itself in stages, and balances once the merge is done (see **PG merges** below). Can be given more than once. Refuses a pool whose PG autoscaler is on or whose `pg_num_min` is higher. |
| `--failure-domain POOL:TYPE` | Change POOL's failure domain to TYPE (e.g. `rack`) without moving all its data at once (see **Failure-domain changes** below). Coral creates a rule like the pool's current one with that failure domain, named `POOL-TYPE` (for an erasure-coded pool, from a copy of its erasure-code profile). Can be given more than once. |
| `--crush-rule POOL:RULE` | The same, switching POOL to an existing rule RULE: a simple take/choose/emit rule of the pool's type over the same OSDs as its current rule. |
| `--watch [SECONDS]` | `--preview`, redrawn every SECONDS (default 10) until Ctrl-C (see **Watching** below). Read-only; can't be combined with `--apply` or the pool options. |
| `--preview-pgs` | After the usage table, also print a per-OSD breakdown of future PGs by pool with their target floor/ceil. |

## Watching

`--watch` redraws the `--preview` view in place (on the terminal's alternate screen) every few seconds. Above the table it shows the time, osdmap epoch and any unusual OSD flags; PG counts by state (active+clean, remapped, backfilling, waiting, degraded, ...); how much data is still on its way to OSDs, how fast that's going down and when it should be done, with the mgr's misplaced/degraded ratios and recovery rate when `ceph pg stat` reports them; any pool splitting or merging; and per device class, the range and spread of OSD utilization now and once backfill is done.

If the full table doesn't fit the window, it shows a compact one instead: the fullest OSDs first, then the ones changing most, then more of the fullest, as many as fit, and how many aren't shown. Lines are cut to the window's width.

It stays light on big clusters: the first refresh reads everything `--preview` does, but after that each one reads only `ceph osd dump` and `ceph pg dump pgs_brief` (PG states and up/acting sets, a few MB even for tens of thousands of PGs, instead of hundreds of MB for a full `pg dump`) and reuses the PG sizes it has. It reads everything again every 5 minutes, and whenever the CRUSH map, the OSDs or a pool's PG count, size or rule changes. If a refresh takes a while, the interval stretches to twice that, and a failed refresh keeps the last frame with an error.

## Simulating a balance

`simulate.py` runs coral's balance against a captured cluster instead of a live one, and graphs how full each OSD gets along the way:

```
./simulate.py CAPTURE [-o report.html] [--max-backfills N] [--rate MIB_S] [--jitter F] [--interval S] [--max-days D] [--title T] [-v]
```

CAPTURE is a `.tar.gz` or a directory holding `osd_dump.json`, `pg_dump.json`, `osd_crush_rule_dump.json` and `osd_crush_tree_shadow.json` (the JSON output of `ceph osd dump`, `ceph pg dump`, `ceph osd crush rule dump` and `ceph osd crush tree --show-shadow`). It doesn't need the `rados` bindings or a cluster.

To capture a cluster, run `capture.sh` wherever the `ceph` CLI works (all its commands are read-only):

```bash
./capture.sh [-o DIR] [NAME]     # writes NAME.tar.gz (default NAME: ceph-YYYYMMDD)
CEPH="cephadm shell -- ceph" ./capture.sh mycluster    # if ceph needs running some other way
```

Coral plans and applies the balance with its own code, the way `--apply` does, against a model of the cluster with a simulated clock:
- PGs wait for backfill reservations the way Ceph grants them, with `osd_max_backfills` = `--max-backfills` (default 1, what mclock allows).
- Each backfill copies its shard at `--rate` MiB/s (default 50), varied by up to `--jitter` (default ±25%).
- The OSDs a backfill writes to fill up as it runs, and the OSDs it leaves drop the shard when it finishes.
- Raw usage is proportional to data: each OSD's raw usage (`kb_used`) divided by the logical size of its PGs gives its overhead (BlueStore allocation, EC padding, metadata). A shard that leaves takes its share of that overhead with it, so a drained OSD ends at 0%. A shard that arrives costs the receiving OSD's ratio.
- Rounds run every `--interval` seconds (default 60). Stretches where nothing can change are skipped, so a multi-day balance on a large cluster simulates in minutes.

While it runs, a status line on stderr shows the simulated time, PGs backfilling and waiting, PGs with upmaps (`pg_upmap_items`) and the upmap mappings (from→to pairs) in them, and data moved. On a terminal it's rewritten in place; otherwise (or with `-v`) it's printed as a new line every 10 seconds (every round with `-v`).

When it's done it prints a summary (data moved, simulated time, PGs with upmaps and mappings at the start and end, utilization range and spread per device class at the start and end, and when each class was balanced: from then on its fullest and emptiest OSDs stay within half a point of where they end) and writes an HTML report (default `<capture name>.html`):
- one chart per device class: the min-to-max band, the median, the fullest and emptiest OSDs at the start, OSDs being drained (out, or CRUSH weight ~0), and nearfull/backfillfull; hover a line to see its OSD, or tick the box to draw every OSD. Draining OSDs are drawn on their own and left out of the class's range, spread and band;
- a chart of PGs backfilling and waiting, and data moved, over time;
- a chart of the PGs with upmaps and the upmap mappings in them, over time.

The page loads its charting library (uPlot) from a CDN.

Not modelled: client I/O and data growth, recovery of degraded PGs (every PG is treated as active), peering delays, and OSDs sharing bandwidth between backfills.

## Pre-flight checks

Before anything else, coral checks the cluster and prints what it finds, in every mode:

- **Errors** stop `--apply` before it changes anything (a dry run still prints its plan):
  - the mgr balancer is on (`ceph balancer off`): it would fight coral's changes;
  - `require_min_compat_client` is older than luminous: the mons reject upmap commands.
- **Warnings**:
  - `norebalance` or `nobackfill` is set: no data moves, so with `--apply` coral starts no new changes until the flag is unset (it keeps checking every round);
  - `norecover` is set: degraded PGs won't recover, and coral only steps a PG once it's active+clean;
  - the balancer's state couldn't be read.

While running, coral stops if the balancer is turned on, and retries a round if a query to the mons fails (giving up after 5 failed rounds in a row). Any failed query exits with an error instead of a traceback.

## Pool split suggestions

A pool whose PGs are large compared with its drives can't be balanced finely: every PG that moves shifts its whole size, so OSDs can only be evened out to within about one PG. When a pool's average PG shard is more than 3% of the smallest drive (in OSD) its CRUSH rule uses, coral suggests splitting it, in every mode including `--preview`: it prints the PG size, the suggested `pg_num` and the command to set it. The suggestion is the smallest power of two that brings PG shards to 1% of that drive (about 100 PG shards per full drive), capped so the pool's OSDs average no more than `mon_max_pg_per_osd` PG shards (read from `ceph config dump`, default 250); pools with the largest PGs come first and share that budget. Each suggestion ends with the `--split POOL:PG_NUM` option that does it: coral starts the split, speeds it up (see **PG splits** below) and then balances the smaller PGs. If the PG autoscaler is on for the pool, it says to turn it to `warn` first, or the autoscaler would shrink the pool back.

## How it works

1. **Gather cluster state** — OSD capacity and status, PG placement (acting and up sets), pool metadata, CRUSH rules (including the set of OSDs each rule can target), and the cluster `backfillfull_ratio`. Per-OSD min/max PG targets for each pool are also derived from each OSD's CRUSH-weight share among the rule's eligible OSDs, scaled by `pg_num` and pool size. A failure domain can hold at most one shard of each PG, so a domain whose weight share asks for more (e.g. a cage with more than 1/7 of the weight under an EC 4+3 rule) is capped at `pg_num` shards, and the rest is shared among the other domains by weight.
2. **Calculate usage** — for each OSD, sum the data it holds today (acting set) and where it will land after backfill completes (up set). Erasure-coded pools distribute `num_bytes / k` per OSD; replica pools distribute the full `num_bytes`.
3. **Rebuild existing upmaps** — undo every existing `pg_upmap_items` entry to recover the placement CRUSH computes on its own, then keep only the entries that move a PG from an over-target OSD toward an under-target one. No OSD is left with upmaps moving data both onto and off it in the same pool.
4. **Balance off-target OSDs** — pools are balanced largest shards first. For each pool, the most over-target OSD has one of its PGs redirected (via a new `pg-upmap-items` entry) to the most under-target OSD that the pool's CRUSH rule allows and that doesn't collide on failure domain with the PG's other replicas. Repeats until no valid moves remain for the pool.
5. **Balance bytes** — each pool's range is only floor..floor+1 PGs per OSD, and which OSDs get the extra PG is free to choose. Coral gives it to the OSDs that are emptiest in bytes so far (projected utilization), so smaller pools fill in around the larger ones: among equally good moves, the fullest OSD gives and the emptiest receives. Then a byte pass moves shards from fuller to emptier OSDs while both stay within their range, if their utilization differs by at least 1 percentage point, the shard is at least 0.1% of the receiver's size, and the receiver doesn't end up fuller than the donor.
6. **Display results** — a color-coded table shows each OSD's size, current usage, future usage, and the delta.
7. **Apply changes** — one shard per PG at a time. All of a PG's backfill flows through its primary OSD, and the PG holds a backfill reservation on the primary and every target OSD until the whole PG is done, so moving every shard of a wide EC PG at once is slow and blocks other PGs on those OSDs. Instead, each round sends every settled PG the upmap items for its next single-shard step, once that backfill can start right away (see **Backfill slots** below). Every step keeps the PG's failure domains distinct — the mon cancels all of a PG's upmap items if they put two OSDs in one failure domain — so when shards have to trade failure domains (shard 1 moving into the domain shard 2 is leaving, and so on round a cycle) and no single shard can move alone, one of them first hops to a temporary OSD in a failure domain the PG doesn't use or want. The rest then move one at a time and the hopping shard goes to its target last, which costs one extra shard move. Only if no such OSD exists does coral change the fewest shards together that is valid.

**Degraded PGs.** A PG whose state includes `degraded` or `undersized` has data with fewer copies than it should, and coral puts its recovery ahead of balancing: it says so (even with `--preview`) and, with `--apply`, holds off balancing until no PG is degraded. Every `--interval` seconds:

- every remapped PG that isn't degraded is pinned to the OSDs that hold its data now, like upmap-remapped, so no rebalancing competes with recovery for backfill slots;
- each degraded PG keeps its surviving shards where they are (a shard that was on its way somewhere else is pinned back), and each missing shard is rebuilt on an OSD chosen to spread the rebuilds over as many OSDs as possible, so they run in parallel instead of queueing on the few OSDs CRUSH happened to pick. The choice goes to the OSD with the fewest rebuilds headed its way, then to one that stays below `nearfull_ratio`, then to Ceph's own pick, then to the emptiest, always within the pool's CRUSH rule and failure domains. No rebuild is sent past `backfillfull_ratio` (or `full_ratio`, if lower): Ceph wouldn't start a backfill there. A rebuild that has started, or whose target coral or an existing upmap already chose, keeps it while it's still valid.

Coral also says when recovery can't finish as the cluster stands, and why:

- **No failure domain left**: the pool's CRUSH rule puts every shard of a PG in a different host (rack, ...), and fewer hosts with up and in OSDs remain than the PG has shards. Only adding a host (or the failed OSDs coming back) lets those PGs recover; coral prints a warning saying so.
- **No room**: every OSD a missing shard may go to (the rule's OSDs in a failure domain its PG doesn't use) would pass `backfillfull_ratio`. If the pool's other OSDs have room below `nearfull_ratio`, moving data off the full OSDs makes space, so coral plans the balance and lets through just the steps that move a shard off one of those full OSDs onto an OSD that isn't, and doesn't pin remapped PGs that do the same (such as CRUSH sending data to newly added OSDs). The rebuilds follow as space frees up. If the other OSDs don't have room either (or can't take the data: in a pool spread over exactly as many failure domains as it has shards, data can only move within its own domain), the warning gives roughly how much capacity to add and where. Once capacity is added, the same check lets the balancing moves through on its own.

A missing shard whose OSD is down but not yet out has no target in Ceph's up set; coral leaves it alone until Ceph marks the OSD out (never, while `noout` is set). Once no PG is degraded, coral plans and applies the balance as usual. The dry run prints the recovery pins, and the usage table shows where they put the data, instead of a balance plan.

**PG splits.** When a pool is splitting (its `pg_num` or `pgp_num` is still growing toward its target, or `--split` just raised it), coral says so and, with `--apply`, speeds the split up before balancing anything. Each `pgp_num` step moves data into the new PGs, and the mgr only takes the next step while less than `target_max_misplaced_ratio` of the cluster's data (in any pool) is misplaced, so a split normally waits on backfill after every step. Instead, like [upmap-remapped](https://github.com/cernceph/ceph-scripts/blob/master/tools/upmap/upmap-remapped.py), coral pins every remapped PG in the cluster to the OSDs that hold its data now (upmap items that make its up set match its acting set), so nothing stays misplaced and the mgr can raise `pgp_num` again straight away. It does this every 10 seconds (or `--interval`, if shorter) while the split runs, reading only `ceph pg dump pgs_brief` (states and up/acting sets, a small fraction of a full `pg dump`). Once no pool is splitting, coral plans and applies the balance as usual, which moves the data to its final place one shard at a time. Merging pools aren't pinned: their PGs have to move to merge (see below). The dry run prints the pins it would set instead of a balance plan.

**PG merges.** A PG merges into its parent (the PG with the same number minus its top bit: going from 256 to 128 PGs, 5.ff merges into 5.7f) only once both are active+clean on exactly the same OSDs and the parent has no upmap items. Left to Ceph, each `pgp_num` step moves the next PGs onto their parent's CRUSH placement, paced by `target_max_misplaced_ratio`, and a parent with upmap items (from a balancer, or coral) can stall the merge for good. With `--merge POOL:PG_NUM`, or when a pool's `pg_num` has already been lowered, coral runs the merge before balancing anything, in rounds every 10 seconds:

- each PG that's about to merge is moved onto its parent's CRUSH placement ahead of time, one shard at a time as backfill slots free up, highest PG first (the order the mgr merges them); a PG that more PGs still merge into waits until they have;
- each parent drops its upmap items and goes back to its CRUSH placement, a shard at a time too;
- with `--merge`, once every PG of a stage is in place, coral lowers `pg_num` itself (`ceph osd pool set POOL pg_num N`). A stage is as far as the pool can merge with the PGs that are ready, e.g. 256 to 128, then 128 to 64. When `pgp_num` drops, a moved PG's CRUSH placement becomes its parent's: its upmap items no longer apply, nothing is misplaced, and the mgr can merge it straight away.

Remapped PGs in other pools are pinned meanwhile, as during a split. The dry run prints the first round's commands and how far each merge has got.

**Failure-domain changes.** Switching a pool's CRUSH rule (say from one copy per host to one copy per rack) gives every PG a new placement at once, and all of its data moves together. With `--failure-domain` or `--crush-rule`, coral makes the change before balancing anything:

1. It moves only the shards that would break the new rule (e.g. two copies of a PG in one rack) to OSDs in failure domains the PG doesn't use yet, one shard at a time as backfill slots free up, spread over many OSDs and below backfillfull. Every step stays valid under the current rule too, since the mons check upmap items against the rule the pool has now. Nothing moves while `norebalance` or `nobackfill` is set.
2. Once every PG fits the new rule, it creates the rule if needed, sets `norebalance`, switches the pool (`ceph osd pool set POOL crush_rule RULE`), and, as Ceph reports each PG under the new rule, pins it to the OSDs that hold its data (like upmap-remapped), so nothing is misplaced. Then it unsets `norebalance`, always (on errors and Ctrl-C too), and only if it set it.
3. It balances under the new rule as usual.

Moving to a looser failure domain (rack to host) needs no moves at all, only the pins. Coral refuses a change when there are fewer failure domains of the new type than the pool has shards, when a failure domain would pass backfillfull holding its share of the pool (each PG puts at most one shard in it), when the pool is splitting or merging, or when the rule isn't a simple one over the same OSDs (changing the root or device class would move every PG anyway). The dry run prints how many PGs already fit, the first round of moves, and the commands for the switch.

**Backfill slots.** Coral only changes a PG's upmap items when its backfill will start right away rather than wait in `backfill_wait`. Each OSD runs `osd_max_backfills` backfills as a PG's primary, and as many again as a backfill target; recovery uses the same slots. Each round coral counts the slots that backfilling, recovering and queued PGs hold, and sends a PG's next step only if its primary and the OSD the shard moves to both have one free, picking a step (or temporary home) whose target has a free slot when the PG has a choice. The rest keep their current items until a later round. Then all misplaced data is moving, and a re-plan can still change what hasn't started. A freed slot can sit idle until the next round, so with short backfills a shorter `--interval` helps.

PGs that are already waiting in `backfill_wait` when coral starts (or re-plans) are pinned first, like [upmap-remapped](https://github.com/cernceph/ceph-scripts/blob/master/tools/upmap/upmap-remapped.py): coral gives each one the upmap items that make its up set match its acting set, so it stops waiting and is active+clean where its data is. Coral then plans from there, and the PG moves one shard at a time once a slot is free (or stays put, if that's where it balances best). PGs that are degraded or have an OSD out in their acting set are left alone; during a split, the split hold above pins every remapped PG instead. The dry run prints the pins and plans as if they were set; `--preview` doesn't pin anything.

The limit comes from `ceph config dump` every round, resolved for each OSD the way the mons do (`osd.N` over `osd` over `global`, with `host:`, `rack:`, `class:` and other masks). Under the mclock scheduler (the default `osd_op_queue` from quincy on) an OSD holds `osd_max_backfills` at 1 unless `osd_mclock_override_recovery_settings` is true, and coral assumes the same. Settings in an OSD's local `ceph.conf` aren't visible to coral: use `--max-backfills` if they differ.

Full OSDs come first. Each PG's next step moves the shard off its fullest OSD, and while any PG with a planned move off a nearfull OSD (at or above the cluster's `nearfull_ratio`) can step or is backfilling, only those PGs start — the rest wait. Otherwise the free backfill slots go to the moves for the OSDs furthest from where they'll end up: the most any OSD a move takes data off is above its final fill, or any OSD it brings data to is below its own. Ties go to the move off the fullest OSD. "Fill" counts the backfills already moving data onto and off each OSD, so once enough is on its way off the OSD furthest above its goal to bring it level with the next one, that OSD's moves start too. The OSDs furthest from their goal get there early in the balance instead of whenever their PGs' turn comes. Moves that only undo old upmaps (sending shards back where CRUSH puts them) leave their OSDs about as full as they were, so they rank low and take the slots the balancing moves leave free.

An OSD that's swapping a lot of shards fills only as fast as its own backfill slots allow, while the data leaving it is limited only by the other OSDs' slots. So an OSD more than 3 points below where it'll end up doesn't give up more data while data is still on its way to it: counting what's already leaving as gone, it waits until that has landed. The same goes the other way round: an OSD more than 3 points above where it'll end up doesn't take more data while some is still on its way off it. Otherwise an emptier OSD can shed as fast as it fills and stay well below the rest until the end, and a fuller one can get fuller first.

OSDs also don't fill up on the way. A step only starts if every OSD it moves data to stays at or below `--max-fill` (default: the cluster's `nearfull_ratio`), counting what the OSD holds now plus every backfill already on its way to it. The exception is an OSD that ends up fuller than that once balanced: it may fill up to its final level. An OSD that both receives and gives data would otherwise tend to receive first: its incoming moves only need its own backfill slot, while its outgoing ones compete for slots elsewhere. So when an OSD's incoming moves are held back, moves taking data off it start first. If nothing at all is moving and every remaining step is held back, the one that overshoots least goes, so the balance can't deadlock. Planning never adds a move that would take an OSD past `backfillfull_ratio` (Ceph would hold it as `backfill_toofull`), and keeps an existing upmap if dropping it would send data back onto an OSD past that ratio.

## Output

```
OSD  | Class | Weight   | Size        | Current Usage              | Future Usage               | Change
-----+-------+----------+-------------+----------------------------+----------------------------+----------------------------
0    | hdd   |  1.00000 |  3726.0 GiB |  800.3 GiB   21.5%   42 PGs |  850.1 GiB   22.8%   44 PGs |  +49.8 GiB    +1.3%   +2 PGs
```

Usage percentage is color-coded: green (>0%), yellow (>80%), red (>90%), bright red (>100%).

On a terminal the tables use box-drawing characters. When the output goes anywhere else (`watch`, a pipe, a file), they use plain ASCII (`+`, `-`, `|`) instead: some builds of procps `watch`, e.g. 3.3.17 without its UTF-8 support, drop every non-ASCII byte, which would erase the borders. `watch --color ./coral.py --preview` keeps the colors.
