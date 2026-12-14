import json
import re

import pytest

import coral
import simulate

GiB = 1024 ** 3
HOSTS = {0: "host0", 1: "host0", 2: "host1", 3: "host1", 4: "host2", 5: "host2"}


def synthetic_capture(kb_used=True):
    """3 hosts x 2 OSDs; a replicated (size 2) and an EC 2+1 pool whose PGs
    CRUSH put only on the first OSD of each host, so those are full and the
    others empty."""
    osds = sorted(HOSTS)
    nodes = [{"id": -1, "name": "default", "type": "root", "children": [-2, -3, -4]}]
    for h in range(3):
        nodes.append({"id": -2 - h, "name": f"host{h}", "type": "host", "children": [2 * h, 2 * h + 1]})
    for o in osds:
        nodes.append({"id": o, "name": f"osd.{o}", "type": "osd", "children": [],
                      "crush_weight": 1.0, "device_class": "hdd"})
    rule = lambda rid, name, op: {"rule_id": rid, "rule_name": name, "type": 1 if rid == 0 else 3, "steps": [
        {"op": "take", "item_name": "default"}, {"op": op, "num": 0, "type": "host"}, {"op": "emit"}]}
    pg_stats = []
    shard_bytes = {o: 0 for o in osds}
    for i in range(16):
        up = [[0, 2], [2, 4], [4, 0]][i % 3]
        pg_stats.append({"pgid": f"1.{i:x}", "up": up, "acting": up, "state": "active+clean",
                         "stat_sum": {"num_bytes": GiB}})
        for o in up:
            shard_bytes[o] += GiB
    for i in range(8):
        up = [0, 2, 4]
        pg_stats.append({"pgid": f"2.{i:x}", "up": up, "acting": up, "state": "active+clean",
                         "stat_sum": {"num_bytes": 2 * GiB}})
        for o in up:
            shard_bytes[o] += GiB
    osd_stats = []
    for o in osds:
        stat = {"osd": o, "kb": 40 * GiB // 1024}
        if kb_used:
            stat["kb_used"] = shard_bytes[o] // 1024
        osd_stats.append(stat)
    return {
        "osd_dump": {
            "epoch": 1, "crush_version": 1, "flags": "", "require_osd_release": "reef",
            "full_ratio": 0.95, "backfillfull_ratio": 0.9, "nearfull_ratio": 0.85,
            "osds": [{"osd": o, "up": 1, "in": 1, "weight": 1.0} for o in osds],
            "pools": [
                {"pool": 1, "pool_name": "pool1", "type": 1, "size": 2, "crush_rule": 0,
                 "pg_num": 16, "pg_placement_num": 16},
                {"pool": 2, "pool_name": "pool2", "type": 3, "size": 3, "crush_rule": 1,
                 "pg_num": 8, "pg_placement_num": 8, "erasure_code_profile": "ec21"},
            ],
            "erasure_code_profiles": {"ec21": {"k": "2", "m": "1"}},
            "pg_upmap_items": [],
        },
        "pg_dump": {"pg_map": {"pg_stats": pg_stats, "osd_stats": osd_stats}},
        "crush_tree": {"nodes": nodes},
        "crush_rule_dump": [rule(0, "replicated", "chooseleaf_firstn"), rule(1, "ec", "chooseleaf_indep")],
    }


def spread(util):
    return max(util) - min(util)


class TestSimulate:
    def test_finishes_with_every_pg_in_place(self):
        result = simulate.simulate(synthetic_capture(), rate=GiB)
        assert result["status"] == "done"
        assert result["planned"] > 0
        last = result["samples"][-1]
        assert last.backfilling == 0 and last.waiting == 0
        assert all(pg["up"] == pg["acting"] for pg in result["sim"].pgs.values())

    def test_balances_the_osds(self):
        result = simulate.simulate(synthetic_capture(), rate=GiB)
        first, last = result["samples"][0].util, result["samples"][-1].util
        assert max(last) <= max(first)
        assert spread(last) < spread(first)
        # every OSD gets data: the empty second OSD of each host fills up
        assert min(last) > 0

    def test_conserves_bytes(self):
        result = simulate.simulate(synthetic_capture(), rate=GiB)
        sim = result["sim"]
        start = sum(stat["kb_used"] * 1024 for stat in synthetic_capture()["pg_dump"]["pg_map"]["osd_stats"])
        assert sum(sim.used.values()) == pytest.approx(start)

    def test_osds_without_kb_used_count_their_shards(self):
        sim = simulate.SimCluster(synthetic_capture(kb_used=False))
        assert sim.used[0] == 11 * GiB + 8 * GiB     # 11 replicated PGs + 8 EC shards
        assert sim.used[1] == 0

    @pytest.mark.parametrize("limit", [1, 2])
    def test_reservations_stay_within_limit(self, limit):
        result = simulate.simulate(synthetic_capture(), max_backfills=limit, rate=GiB)
        sim = result["sim"]
        assert result["status"] == "done"
        assert max(sim.peak_local.values()) <= limit
        assert max(sim.peak_remote.values()) <= limit

    def test_mon_json_restored(self, monkeypatch):
        original = coral.mon_json

        def boom(*args, **kwargs):
            raise RuntimeError("planning failed")
        monkeypatch.setattr(coral, "plan_upmaps", boom)
        with pytest.raises(RuntimeError):
            simulate.simulate(synthetic_capture())
        assert coral.mon_json is original

    def test_stops_at_max_days(self):
        # 2 GiB EC shards at 1 KiB/s take far longer than the limit
        result = simulate.simulate(synthetic_capture(), rate=1024, max_days=0.01)
        assert result["status"] == "truncated"
        assert result["seconds"] >= 0.01 * 86400


class TestSimCluster:
    def test_idle_rounds_jump_to_the_next_finished_backfill(self):
        sim = simulate.SimCluster(synthetic_capture(), rate=GiB / 1000, jitter=0)    # 1000 s per GiB
        sim.settle()
        sim.mon_command(json.dumps({"prefix": "osd pg-upmap-items", "pgid": "1.0", "id": [0, 1]}), b"")
        sim.sleep(60)               # the round that sent the change: one interval
        assert sim.now == 60 and "1.0" in sim.running
        sim.sleep(60)               # nothing sent: straight to the round after it finishes
        assert sim.now == 1020 and not sim.running
        assert sim.pgs["1.0"]["acting"] == [1, 2]
        assert len(sim.samples.all()) == 3

    def test_queued_backfill_waits_for_a_slot(self):
        sim = simulate.SimCluster(synthetic_capture(), rate=GiB / 100, jitter=0)
        for pgid in ("1.0", "1.3"):     # both have osd.0 as primary
            sim.mon_command(json.dumps({"prefix": "osd pg-upmap-items", "pgid": pgid, "id": [2, 3]}), b"")
        sim.sleep(60)
        assert list(sim.running) == ["1.0"] and list(sim.queue) == ["1.3"]
        state = {pg["pgid"]: pg["state"] for pg in sim.query("pg dump")["pg_map"]["pg_stats"]}
        assert state["1.0"] == "active+remapped+backfilling"
        assert state["1.3"] == "active+remapped+backfill_wait"

    def test_changing_back_cancels_a_waiting_backfill(self):
        sim = simulate.SimCluster(synthetic_capture())
        cmd = {"prefix": "osd pg-upmap-items", "pgid": "1.0", "id": [2, 3]}
        sim.mon_command(json.dumps(cmd), b"")
        assert "1.0" in sim.queue
        sim.mon_command(json.dumps({"prefix": "osd rm-pg-upmap-items", "pgid": "1.0"}), b"")
        assert "1.0" not in sim.queue and sim.pgs["1.0"]["up"] == [0, 2]

    def test_targets_fill_while_backfilling(self):
        sim = simulate.SimCluster(synthetic_capture(), rate=GiB / 100, jitter=0)
        sim.mon_command(json.dumps({"prefix": "osd pg-upmap-items", "pgid": "1.0", "id": [0, 1]}), b"")
        sim.sleep(50)
        assert sim.utilization()[1] * sim.size[1] == pytest.approx(GiB / 2)
        stats = {s["osd"]: s for s in sim.query("pg dump")["pg_map"]["osd_stats"]}
        assert stats[1]["kb_used"] == GiB // 2 // 1024

    def test_stalls_when_nothing_can_move(self):
        sim = simulate.SimCluster(synthetic_capture(), max_backfills=0)
        sim.mon_command(json.dumps({"prefix": "osd pg-upmap-items", "pgid": "1.0", "id": [0, 1]}), b"")
        sim.sleep(60)
        with pytest.raises(simulate.SimulationStalled):
            for _ in range(simulate.STALL_ROUNDS):
                sim.sleep(60)


class TestRawUsage:
    def test_shards_carry_their_osds_overhead(self):
        capture = synthetic_capture()
        stats = {st["osd"]: st for st in capture["pg_dump"]["pg_map"]["osd_stats"]}
        stats[0]["kb_used"] = int(stats[0]["kb_used"] * 1.05)      # osd.0 stores 5% more than its PGs
        sim = simulate.SimCluster(capture, rate=GiB, jitter=0)
        assert sim.amp[0] == pytest.approx(1.05) and sim.base[0] == pytest.approx(0, abs=1024)
        # osd.1 has no data: it gets the cluster's ratio, and keeps what it uses now
        logical = sum(sim.logical[o] for o in (0, 2, 4))
        raw = sum(stats[o]["kb_used"] * 1024 for o in (0, 2, 4))
        assert sim.amp[1] == pytest.approx(raw / logical)
        before = sim.used
        sim.mon_command(json.dumps({"prefix": "osd pg-upmap-items", "pgid": "1.0", "id": [0, 1]}), b"")
        sim.sleep(60)
        after = sim.used
        assert before[0] - after[0] == pytest.approx(1.05 * GiB)
        assert after[1] - before[1] == pytest.approx(sim.amp[1] * GiB)

    def test_drained_osd_ends_empty_and_isnt_counted(self):
        capture = synthetic_capture()
        stats = {st["osd"]: st for st in capture["pg_dump"]["pg_map"]["osd_stats"]}
        stats[4]["kb_used"] = int(stats[4]["kb_used"] * 1.04)
        for node in capture["crush_tree"]["nodes"]:
            if node["id"] == 4:
                node["crush_weight"] = 1.52587890625e-05      # drained: CRUSH weight ~0
        result = simulate.simulate(capture, rate=GiB)
        assert result["status"] == "done"
        assert [o["id"] for o in result["osds"] if o["draining"]] == [4]
        assert result["samples"][-1].util[4] == 0
        ((cls, count, drained, _, end),) = simulate.class_stats(result)
        assert (cls, count, drained) == ("hdd", 5, 1)
        assert end[0] > 0       # the drained OSD isn't the class's minimum
        assert "Draining (no target): osd.4" in simulate.report(result)
        data = simulate.report_data(result)["classes"][0]
        assert data["osds"][data["draining"][0]] == 4
        assert 5 not in data["fullest"] + data["emptiest"]      # index 5 is the draining osd.4


class TestSamples:
    def test_thins_to_the_cap_keeping_first_and_last(self):
        samples = simulate.Samples(cap=10)
        for t in range(100):
            samples.add(simulate.Sample(t, [t], 0, 0, 0))
        kept = samples.all()
        assert len(kept) <= 11
        assert kept[0].t == 0 and kept[-1].t == 99
        assert [s.t for s in kept] == sorted(s.t for s in kept)

    def test_downsample(self):
        samples = [simulate.Sample(t, [t], 0, 0, 0) for t in range(1000)]
        picked = simulate.downsample(samples, points=50)
        assert len(picked) <= 50
        assert picked[0].t == 0 and picked[-1].t == 999


class TestReport:
    def test_html_has_pinned_uplot_and_data(self):
        result = simulate.simulate(synthetic_capture(), rate=GiB)
        page = simulate.render_html(result, "test <cluster>")
        assert simulate.UPLOT_JS in page and "uplot@1.6.30" in page
        assert "test &lt;cluster&gt;" in page
        raw = re.search(r'<script id="data" type="application/json">(.*?)</script>', page, re.S).group(1)
        data = json.loads(raw)
        cls = data["classes"][0]
        assert cls["name"] == "hdd" and len(cls["osds"]) == 6
        assert len(cls["u"][0]) == len(data["x"]) == len(data["moved"])
        assert len(cls["fullest"]) == 3 and len(cls["emptiest"]) == 3

    def test_text_report(self):
        result = simulate.simulate(synthetic_capture(), rate=GiB)
        text = simulate.report(result)
        assert "6 OSDs" in text and "(done)" in text and "hdd: 6 OSDs" in text

    def test_balanced_at(self):
        result = simulate.simulate(synthetic_capture(), rate=GiB)
        at = simulate.balanced_at(result)["hdd"]
        assert 0 < at <= result["seconds"]
        assert f"balanced at {simulate.format_duration(at)}" in simulate.report(result)
        assert "<th>Balanced at</th>" in simulate.render_html(result, "t")

    def test_balanced_at_is_when_the_band_settles(self):
        osds = [{"id": i, "class": "hdd", "size": 1, "draining": False} for i in range(2)]
        samples = [simulate.Sample(t, util, 0, 0, 0) for t, util in
                   [(0, [700, 600]), (10, [690, 640]), (20, [660, 655]), (30, [662, 652]), (40, [660, 655])]]
        assert simulate.balanced_at({"osds": osds, "samples": samples}) == {"hdd": 20}
        assert simulate.balanced_at({"osds": osds, "samples": samples[:1]}) == {"hdd": 0}

    def test_load_capture_from_directory(self, tmp_path):
        capture = synthetic_capture()
        for key, name in simulate.CAPTURE_FILES.items():
            (tmp_path / name).write_text(json.dumps(capture[key]))
        assert simulate.load_capture(str(tmp_path)) == capture

    def test_load_capture_reports_missing_files(self, tmp_path):
        (tmp_path / "osd_dump.json").write_text("{}")
        with pytest.raises(ValueError, match="pg_dump.json"):
            simulate.load_capture(str(tmp_path))


class TestUpmapCounts:
    def test_counts_follow_the_changes(self):
        capture = synthetic_capture()
        capture["osd_dump"]["pg_upmap_items"] = [{"pgid": "1.0", "mappings": [{"from": 1, "to": 0}]}]
        sim = simulate.SimCluster(capture)
        assert (sim.upmaps, sim.mappings) == (1, 1)
        sim.mon_command(json.dumps({"prefix": "osd pg-upmap-items", "pgid": "1.1", "id": [2, 3, 4, 5]}), b"")
        assert (sim.upmaps, sim.mappings) == (2, 3)
        sim.mon_command(json.dumps({"prefix": "osd pg-upmap-items", "pgid": "1.0", "id": [1, 0, 2, 3]}), b"")
        assert (sim.upmaps, sim.mappings) == (2, 4)
        sim.mon_command(json.dumps({"prefix": "osd rm-pg-upmap-items", "pgid": "1.1"}), b"")
        assert (sim.upmaps, sim.mappings) == (1, 2)
        sim.sleep(60)
        assert (sim.samples.latest.upmaps, sim.samples.latest.mappings) == (1, 2)

    def test_simulation_records_and_reports_them(self):
        seen = []
        result = simulate.simulate(synthetic_capture(), rate=GiB, progress=seen.append)
        sim, samples = result["sim"], result["samples"]
        assert samples[0].upmaps == 0 and samples[-1].upmaps == sim.upmaps > 0
        assert samples[-1].mappings == sim.mappings >= sim.upmaps
        assert seen and seen[-1] is samples[-1]
        assert (f"Upmaps: 0 PGs (0 mappings) at the start -> {sim.upmaps} PGs ({sim.mappings} mappings) at the end"
                in simulate.report(result))
        data = simulate.report_data(result)
        assert len(data["upmaps"]) == len(data["mappings"]) == len(data["x"])
        page = simulate.render_html(result, "t")
        assert 'id="upmaps"' in page and "PGs with upmaps" in page


class TestProgressLine:
    class Stream:
        def __init__(self):
            self.text = ""

        def write(self, s):
            self.text += s

        def flush(self):
            pass

    def sample(self, t, upmaps=3, mappings=5):
        return simulate.Sample(t, [], 2, 1, 0, upmaps, mappings)

    def test_rewrites_in_place_at_most_every_interval(self):
        stream, now = self.Stream(), [0.0]
        line = simulate.ProgressLine(stream, True, 1.0, clock=lambda: now[0])
        line(self.sample(60))
        now[0] = 0.5
        line(self.sample(120))      # too soon: not shown
        assert stream.text.count("\r") == 1 and "1 min" in stream.text
        line.done()                 # shows the latest and ends the line
        assert stream.text.count("\r") == 2 and stream.text.endswith("\n")
        assert "upmaps      3" in stream.text and "mappings      5" in stream.text

    def test_lines_without_a_terminal(self):
        stream, now = self.Stream(), [0.0]
        line = simulate.ProgressLine(stream, False, 10.0, clock=lambda: now[0])
        line(self.sample(60))
        now[0] = 11
        line(self.sample(120))
        line.done()                 # the latest was shown already
        assert "\r" not in stream.text and stream.text.count("\n") == 2
