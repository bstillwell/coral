import argparse
import json
import sys
import threading
import re
from unittest.mock import MagicMock
import pytest

import coral
from conftest import make_mock_cluster, GiB, OSD_DUMP, POOLS_EC, PG_DUMP, CRUSH_TREE, CRUSH_RULE_DUMP, EC_PROFILE


class TestGetRuleFailureDomain:
    def test_chooseleaf_step_returns_its_type(self):
        rule = {
            "steps": [
                {"op": "take", "item_name": "default"},
                {"op": "chooseleaf_firstn", "num": 0, "type": "host"},
                {"op": "emit"},
            ]
        }
        assert coral.get_rule_failure_domain(rule) == "host"

    def test_choose_step_returns_its_type(self):
        rule = {
            "steps": [
                {"op": "take", "item_name": "default"},
                {"op": "choose_firstn", "num": 1, "type": "rack"},
                {"op": "emit"},
            ]
        }
        assert coral.get_rule_failure_domain(rule) == "rack"

    def test_last_matching_step_wins(self):
        rule = {
            "steps": [
                {"op": "choose_firstn", "num": 1, "type": "rack"},
                {"op": "chooseleaf_firstn", "num": 0, "type": "host"},
                {"op": "emit"},
            ]
        }
        assert coral.get_rule_failure_domain(rule) == "host"


class TestGetOsdInfo:
    def test_up_in_status(self, mock_cluster, logger):
        result = coral.parse_osd_info(OSD_DUMP, CRUSH_TREE, PG_DUMP)
        assert result[0]["up"] == 1
        assert result[0]["in"] == 1

    def test_size_converted_to_bytes(self, mock_cluster, logger):
        result = coral.parse_osd_info(OSD_DUMP, CRUSH_TREE, PG_DUMP)
        assert result[0]["size"] == 10 * GiB

    def test_device_class(self, mock_cluster, logger):
        result = coral.parse_osd_info(OSD_DUMP, CRUSH_TREE, PG_DUMP)
        assert result[0]["device_class"] == "hdd"

    def test_crush_weight(self, mock_cluster, logger):
        result = coral.parse_osd_info(OSD_DUMP, CRUSH_TREE, PG_DUMP)
        assert result[0]["crush_weight"] == 1.0

    def test_osd_without_stats_has_zero_size(self, logger):
        pg_dump = {"pg_map": {**PG_DUMP["pg_map"], "osd_stats": [{"osd": 0, "kb": 1024}]}}
        result = coral.parse_osd_info(OSD_DUMP, CRUSH_TREE, pg_dump)
        assert result[0]["size"] == 1024 * 1024
        assert result[1]["size"] == 0

    def test_osd_listed_in_several_shadow_trees(self, logger):
        tree = {"nodes": CRUSH_TREE["nodes"] + [
            {"id": -10, "name": "default~hdd", "type": "root", "children": [-11]},
            {"id": -11, "name": "host0~hdd", "type": "host", "children": [0]},
            {"id": 0, "name": "osd.0", "type": "osd", "children": [], "crush_weight": 1.0, "device_class": "hdd"},
        ]}
        result = coral.parse_osd_info(OSD_DUMP, tree, PG_DUMP)
        assert result[0]["crush_weight"] == 1.0
        assert result[0]["device_class"] == "hdd"

    def test_osd_without_crush_location(self, logger):
        # osd.2 is in the OSD map (down/out) but was unlinked from CRUSH
        osd_dump = {**OSD_DUMP, "osds": OSD_DUMP["osds"] + [{"osd": 2, "up": 0, "in": 0}]}
        result = coral.parse_osd_info(osd_dump, CRUSH_TREE, PG_DUMP)
        assert result[2] == {"up": 0, "in": 0, "crush_weight": 0.0, "size": 0, "device_class": "", "crush_location": {}}

    def test_osd_in_crush_but_not_osd_map(self, logger):
        tree = {"nodes": CRUSH_TREE["nodes"] + [
            {"id": 3, "name": "osd.3", "type": "osd", "children": [], "crush_weight": 1.0, "device_class": "hdd"}]}
        result = coral.parse_osd_info(OSD_DUMP, tree, PG_DUMP)
        assert result[3]["in"] == 0 and result[3]["crush_weight"] == 1.0

    def test_display_handles_osd_without_crush_location(self, logger, capsys):
        osd_dump = {**OSD_DUMP, "osds": OSD_DUMP["osds"] + [{"osd": 2, "up": 0, "in": 0, "weight": 0.0}]}
        state = coral.get_cluster_state(make_mock_cluster({"osd dump": osd_dump}), logger)
        coral.calculate_usage(state, logger)
        coral.display_usage(state)
        coral.display_pgs_by_pool(state)
        assert re.search(r"\|\s*2\s*\|", capsys.readouterr().out)    # osd.2's row in the usage table


def prefixes(cluster):
    return [json.loads(c.args[0])["prefix"] for c in cluster.mon_command.call_args_list]


class TestGetClusterState:
    def test_reads_each_query_once(self, mock_cluster, logger):
        coral.get_cluster_state(mock_cluster, logger)
        sent = prefixes(mock_cluster)
        for prefix in ("osd dump", "pg dump", "osd crush tree", "osd crush rule dump"):
            assert sent.count(prefix) == 1, prefix

    def test_requests_shadow_tree(self, mock_cluster, logger):
        coral.read_cluster(mock_cluster)
        tree_cmds = [json.loads(c.args[0]) for c in mock_cluster.mon_command.call_args_list
                     if json.loads(c.args[0])["prefix"] == "osd crush tree"]
        assert tree_cmds and all(c.get("shadow") == "--show-shadow" for c in tree_cmds)

    def test_builds_on_given_osd_dump(self, mock_cluster, logger):
        osd_dump = {**OSD_DUMP, "crush_version": 7, "nearfull_ratio": 0.8}
        state = coral.get_cluster_state(mock_cluster, logger, osd_dump)
        assert "osd dump" not in prefixes(mock_cluster)
        assert state["nearfull_ratio"] == 0.8

    def test_fingerprint_is_of_the_osd_dump_it_was_built_from(self, mock_cluster, logger):
        osd_dump = {**OSD_DUMP, "crush_version": 7}
        state = coral.get_cluster_state(mock_cluster, logger, osd_dump)
        assert state["fingerprint"] == coral.plan_fingerprint(osd_dump)
        # plan_upmaps() hands out that fingerprint, even if the cluster has
        # moved on since: the plan is for the state it was made from
        coral.calculate_usage(state, logger)
        _, fingerprint = coral.plan_upmaps(state, logger)
        assert fingerprint == coral.plan_fingerprint(osd_dump)
        assert fingerprint != coral.plan_fingerprint(OSD_DUMP)

    def test_ec_profiles_from_osd_dump(self, mock_cluster):
        osd_dump = {**OSD_DUMP, "pools": POOLS_EC, "erasure_code_profiles": {"ec-4-2": EC_PROFILE}}
        assert coral.read_cluster(mock_cluster, osd_dump)["ec_profiles"] == {"ec-4-2": EC_PROFILE}
        assert "osd erasure-code-profile get" not in prefixes(mock_cluster)

    def test_ec_profiles_queried_once_when_not_in_osd_dump(self, mock_cluster):
        pools = POOLS_EC + [{**POOLS_EC[0], "pool": 2, "pool_name": "ecpool2"}]
        snapshot = coral.read_cluster(mock_cluster, {**OSD_DUMP, "pools": pools})
        assert snapshot["ec_profiles"] == {"ec-4-2": EC_PROFILE}
        assert prefixes(mock_cluster).count("osd erasure-code-profile get") == 1


class TestGetPgInfo:
    def test_up_and_acting_sets(self, mock_cluster, logger):
        result = coral.parse_pg_info(PG_DUMP, OSD_DUMP)
        assert result["1.0"]["up"] == [1]
        assert result["1.0"]["acting"] == [0]

    def test_num_bytes(self, mock_cluster, logger):
        result = coral.parse_pg_info(PG_DUMP, OSD_DUMP)
        assert result["1.0"]["num_bytes"] == GiB

    def test_upmaps_parsed_as_tuples(self, mock_cluster, logger):
        result = coral.parse_pg_info(PG_DUMP, OSD_DUMP)
        assert result["1.0"]["upmaps"] == [(0, 1)]

    def test_pg_without_upmap_has_empty_list(self, logger):
        result = coral.parse_pg_info(PG_DUMP, {**OSD_DUMP, "pg_upmap_items": []})
        assert result["1.0"]["upmaps"] == []


class TestGetPoolInfo:
    def test_replica_pool_fields(self, mock_cluster, logger):
        result = coral.parse_pool_info(OSD_DUMP, {})
        assert result[1]["type"] == "replica"
        assert result[1]["name"] == "rbd"
        assert result[1]["size"] == 3
        assert "k" not in result[1]

    def test_ec_pool_k_and_m_from_profile(self):
        result = coral.parse_pool_info({**OSD_DUMP, "pools": POOLS_EC}, {"ec-4-2": EC_PROFILE})
        assert result[1]["type"] == "erasure"
        assert result[1]["k"] == 4
        assert result[1]["m"] == 2


class TestGetBackfillfullRatio:
    def test_returns_value_from_cluster(self, mock_cluster, logger):
        assert coral.parse_backfillfull_ratio(OSD_DUMP, logger) == 0.9

    def test_defaults_to_0_95_when_missing(self, logger):
        osd_dump = {k: v for k, v in OSD_DUMP.items() if k != "backfillfull_ratio"}
        assert coral.parse_backfillfull_ratio(osd_dump, logger) == 0.95


class TestGetCrushRules:
    def test_indexed_by_rule_id(self, mock_cluster, logger):
        result = coral.parse_crush_rules(CRUSH_RULE_DUMP, CRUSH_TREE, logger)
        assert 0 in result
        assert result[0]["name"] == "replicated_rule"

    def test_steps_preserved(self, mock_cluster, logger):
        result = coral.parse_crush_rules(CRUSH_RULE_DUMP, CRUSH_TREE, logger)
        assert len(result[0]["steps"]) == 3

    def test_includes_valid_osds(self, mock_cluster, logger):
        result = coral.parse_crush_rules(CRUSH_RULE_DUMP, CRUSH_TREE, logger)
        assert result[0]["valid_osds"] == [0, 1]

    def test_resolves_device_class_shadow_buckets(self, logger):
        shadow_tree = {
            "nodes": [
                {"id": -1, "name": "default", "type": "root", "children": [-2, -3]},
                {"id": -2, "name": "host0", "type": "host", "children": [0]},
                {"id": -3, "name": "host1", "type": "host", "children": [1]},
                {"id": 0, "name": "osd.0", "type": "osd", "children": []},
                {"id": 1, "name": "osd.1", "type": "osd", "children": []},
                {"id": -10, "name": "default~hdd", "type": "root", "children": [-11]},
                {"id": -11, "name": "host0~hdd", "type": "host", "children": [0]},
                {"id": -20, "name": "default~ssd", "type": "root", "children": [-21]},
                {"id": -21, "name": "host1~ssd", "type": "host", "children": [1]},
            ]
        }
        rules = [
            {"rule_id": 0, "rule_name": "hdd_rule", "steps": [
                {"op": "take", "item_name": "default~hdd"},
                {"op": "chooseleaf_firstn", "num": 0, "type": "host"},
                {"op": "emit"},
            ]},
            {"rule_id": 1, "rule_name": "ssd_rule", "steps": [
                {"op": "take", "item_name": "default~ssd"},
                {"op": "chooseleaf_firstn", "num": 0, "type": "host"},
                {"op": "emit"},
            ]},
        ]
        result = coral.parse_crush_rules(rules, shadow_tree, logger)
        assert result[0]["valid_osds"] == [0]
        assert result[1]["valid_osds"] == [1]
        logger.warning.assert_not_called()


class TestGetOsdsInBucket:
    nodes = {
        -1: {"id": -1, "name": "default", "type": "root", "children": [-2, -3]},
        -2: {"id": -2, "name": "host0", "type": "host", "children": [0]},
        -3: {"id": -3, "name": "host1", "type": "host", "children": [1]},
        0: {"id": 0, "name": "osd.0", "type": "osd", "children": []},
        1: {"id": 1, "name": "osd.1", "type": "osd", "children": []},
    }

    def test_returns_all_osds_under_root(self):
        assert coral.get_osds_in_bucket(-1, self.nodes) == {0, 1}

    def test_returns_only_osds_under_host(self):
        assert coral.get_osds_in_bucket(-2, self.nodes) == {0}

    def test_returns_self_when_given_an_osd(self):
        assert coral.get_osds_in_bucket(0, self.nodes) == {0}

    def test_returns_empty_for_unknown_id(self):
        assert coral.get_osds_in_bucket(999, self.nodes) == set()


class TestGetOsdBucketMaps:
    def test_maps_osds_to_host_bucket(self, mock_cluster, logger):
        result = coral.parse_osd_bucket_maps(CRUSH_RULE_DUMP, CRUSH_TREE)
        assert "host" in result
        assert result["host"][0] == "host0"
        assert result["host"][1] == "host1"

    def test_osd_failure_domain_maps_each_osd_to_itself(self, logger):
        # A rule whose failure domain is the OSD itself must produce a
        # populated bucket map (each OSD as its own unique bucket), not the
        # empty dict that falls out of walking the CRUSH tree for an
        # 'osd'-type ancestor that never exists.
        rules = [
            {"rule_id": 0, "rule_name": "osd_rule", "steps": [
                {"op": "take", "item_name": "default"},
                {"op": "chooseleaf_firstn", "num": 0, "type": "osd"},
                {"op": "emit"},
            ]},
        ]
        result = coral.parse_osd_bucket_maps(rules, CRUSH_TREE)
        assert result["osd"] == {0: "osd.0", 1: "osd.1"}

    def test_ignores_device_class_shadow_buckets(self, logger):
        # Shape of real 'osd crush tree --show-shadow' output: shadow buckets
        # come after the real ones and each OSD is listed once per tree. The
        # shadow host would otherwise overwrite the OSD's real parent and the
        # failure domain would come back as 'host0~hdd' instead of 'host0'.
        shadow_tree = {
            "nodes": [
                {"id": -1, "name": "default", "type": "root", "children": [-2, -3]},
                {"id": -2, "name": "host0", "type": "host", "children": [0]},
                {"id": 0, "name": "osd.0", "type": "osd", "children": []},
                {"id": -3, "name": "host1", "type": "host", "children": [1]},
                {"id": 1, "name": "osd.1", "type": "osd", "children": []},
                {"id": -10, "name": "default~hdd", "type": "root", "children": [-11, -12]},
                {"id": -11, "name": "host0~hdd", "type": "host", "children": [0]},
                {"id": 0, "name": "osd.0", "type": "osd", "children": []},
                {"id": -12, "name": "host1~hdd", "type": "host", "children": [1]},
                {"id": 1, "name": "osd.1", "type": "osd", "children": []},
            ]
        }
        result = coral.parse_osd_bucket_maps(CRUSH_RULE_DUMP, shadow_tree)
        assert result["host"] == {0: "host0", 1: "host1"}


class TestCalculatePgDistribution:
    @staticmethod
    def _state(osd_weights, pools, valid_osds, in_status=None):
        in_status = in_status or {}
        return {
            "osds": {
                osd_id: {"crush_weight": w, "in": in_status.get(osd_id, 1)}
                for osd_id, w in osd_weights.items()
            },
            "pools": pools,
            "crush_rules": {0: {"name": "r", "steps": [], "valid_osds": valid_osds}},
        }

    def test_equal_weights_split_evenly(self, logger):
        state = self._state(
            {0: 1.0, 1: 1.0},
            {1: {"crush_rule": 0, "pgs": 128, "size": 2}},
            valid_osds=[0, 1],
        )
        coral.calculate_pg_distribution(state, logger)
        # 0.5 * 128 * 2 = 128
        assert state["osds"][0]["target_pgs_by_pool"][1] == (128, 128)
        assert state["osds"][1]["target_pgs_by_pool"][1] == (128, 128)

    def test_uneven_division_floors_and_ceils(self, logger):
        state = self._state(
            {0: 1.0, 1: 1.0, 2: 1.0},
            {1: {"crush_rule": 0, "pgs": 100, "size": 1}},
            valid_osds=[0, 1, 2],
        )
        coral.calculate_pg_distribution(state, logger)
        # (1/3) * 100 * 1 = 33.333… → (33, 34)
        for osd_id in [0, 1, 2]:
            assert state["osds"][osd_id]["target_pgs_by_pool"][1] == (33, 34)

    def test_zero_weight_osd_gets_zero_target(self, logger):
        state = self._state(
            {0: 1.0, 1: 1.0, 2: 0.0},
            {1: {"crush_rule": 0, "pgs": 128, "size": 2}},
            valid_osds=[0, 1, 2],
        )
        coral.calculate_pg_distribution(state, logger)
        assert state["osds"][2]["target_pgs_by_pool"][1] == (0, 0)
        # The two real OSDs split the full 256 PG·replicas
        assert state["osds"][0]["target_pgs_by_pool"][1] == (128, 128)
        assert state["osds"][1]["target_pgs_by_pool"][1] == (128, 128)

    def test_tiny_weight_treated_as_zero(self, logger):
        state = self._state(
            {0: 1.0, 1: 0.00005},  # below 0.0001 threshold
            {1: {"crush_rule": 0, "pgs": 128, "size": 1}},
            valid_osds=[0, 1],
        )
        coral.calculate_pg_distribution(state, logger)
        assert state["osds"][1]["target_pgs_by_pool"][1] == (0, 0)
        assert state["osds"][0]["target_pgs_by_pool"][1] == (128, 128)

    def test_ec_pool_uses_size_as_k_plus_m(self, logger):
        state = self._state(
            {o: 1.0 for o in range(22)},
            {1: {"crush_rule": 0, "pgs": 64, "size": 11}},  # 8+3 EC
            valid_osds=list(range(22)),
        )
        coral.calculate_pg_distribution(state, logger)
        # 64 * 11 / 22 = 32
        assert state["osds"][0]["target_pgs_by_pool"][1] == (32, 32)

    def test_osd_not_in_valid_osds_has_no_entry_for_that_pool(self, logger):
        state = self._state(
            {0: 1.0, 1: 1.0, 2: 1.0},
            {1: {"crush_rule": 0, "pgs": 128, "size": 3}},
            valid_osds=[0, 1],
        )
        coral.calculate_pg_distribution(state, logger)
        assert 1 not in state["osds"][2]["target_pgs_by_pool"]

    def test_all_zero_weights_yields_zero_targets(self, logger):
        state = self._state(
            {0: 0.0, 1: 0.0},
            {1: {"crush_rule": 0, "pgs": 128, "size": 3}},
            valid_osds=[0, 1],
        )
        coral.calculate_pg_distribution(state, logger)
        assert state["osds"][0]["target_pgs_by_pool"][1] == (0, 0)
        assert state["osds"][1]["target_pgs_by_pool"][1] == (0, 0)

    def test_out_osd_gets_zero_target_and_doesnt_pull_share(self, logger):
        # OSD 2 is OUT — its weight must not be counted in total_weight, so
        # OSDs 0 and 1 split the full pool share between themselves.
        state = self._state(
            {0: 1.0, 1: 1.0, 2: 1.0},
            {1: {"crush_rule": 0, "pgs": 128, "size": 2}},
            valid_osds=[0, 1, 2],
            in_status={0: 1, 1: 1, 2: 0},
        )
        coral.calculate_pg_distribution(state, logger)
        assert state["osds"][2]["target_pgs_by_pool"][1] == (0, 0)
        assert state["osds"][0]["target_pgs_by_pool"][1] == (128, 128)
        assert state["osds"][1]["target_pgs_by_pool"][1] == (128, 128)

    def test_oversized_failure_domain_is_capped_at_one_shard_per_pg(self, logger):
        # EC 4+3 over cages: cage "big" has 22 of 148 weight, i.e. 133.2 of the
        # 896 shards, but a PG can only put one shard in it: 128.
        weights = {0: 8.0, 1: 14.0, **{o: 14.0 for o in range(2, 10)}, 10: 14.0}
        cages = {0: "big", 1: "big", **{o: f"cage{o}" for o in range(2, 11)}}
        state = self._state(weights, {1: {"crush_rule": 0, "pgs": 128, "size": 7}},
                            valid_osds=list(weights))
        state["crush_rules"][0]["steps"] = [{"op": "chooseleaf_indep", "num": 0, "type": "cage"}]
        state["osd_bucket_maps"] = {"cage": cages}
        coral.calculate_pg_distribution(state, logger)
        targets = {o: state["osds"][o]["target_pgs_by_pool"][1] for o in weights}
        assert targets[0] == (46, 47) and targets[1] == (81, 82)    # 128 * 8/22, 128 * 14/22
        # the 768 shards left are shared by the other 126 weight: 85.33 per cage
        assert all(targets[o] == (85, 86) for o in range(2, 11))

    def test_capped_ideals_repeats_until_no_domain_is_over(self):
        # 3 shards per PG over 4 domains. A has half the weight: capped at 10
        # (of 30 shards); then B's share of the remaining 20 (12.5 of 20 over
        # weight 4) is too much as well.
        weights = {0: 8.0, 1: 5.0, 2: 1.5, 3: 1.5}
        ideals = coral.capped_ideals(weights, {0: "A", 1: "B", 2: "C", 3: "D"}, 10, 3)
        assert ideals == {0: 10, 1: 10, 2: 5, 3: 5}

    def test_invoked_by_get_cluster_state(self, mock_cluster, logger):
        state = coral.get_cluster_state(mock_cluster, logger)
        # Fixture: 2 equal-weight OSDs, pool 1 with 128 PGs, size 3. Each OSD
        # can hold one copy of each PG at most.
        assert state["osds"][0]["target_pgs_by_pool"][1] == (128, 128)


class TestCalculateUsage:
    def test_acting_set_populates_current_usage(self, base_cluster_state, logger):
        coral.calculate_usage(base_cluster_state, logger)
        assert base_cluster_state["osds"][0]["current_usage"] == GiB
        assert base_cluster_state["osds"][0]["current_pgs"] == 1
        assert base_cluster_state["osds"][0]["current_pgs_by_pool"][1] == 1

    def test_up_set_populates_future_usage(self, base_cluster_state, logger):
        coral.calculate_usage(base_cluster_state, logger)
        assert base_cluster_state["osds"][1]["future_usage"] == GiB
        assert base_cluster_state["osds"][1]["future_pgs"] == 1
        assert base_cluster_state["osds"][1]["future_pgs_by_pool"][1] == 1

    def test_ec_pool_divides_bytes_by_k(self, logger):
        state = {
            "osds": {
                0: {"size": 10 * GiB, "current_usage": 0, "current_pgs": 0, "future_usage": 0, "future_pgs": 0},
            },
            "pgs": {
                "2.0": {"up": [], "acting": [0], "state": ["active"], "num_bytes": 4 * GiB, "upmaps": []}
            },
            "pools": {
                2: {"name": "ecpool", "type": "erasure", "crush_rule": 0, "pgs": 1, "size": 6, "k": 4, "m": 2}
            },
            "backfillfull_ratio": 0.9,
            "upmap_queue": {},
        }
        coral.calculate_usage(state, logger)
        assert state["osds"][0]["current_usage"] == GiB  # 4 GiB / k=4

    def test_crush_item_none_is_skipped(self, logger):
        state = {
            "osds": {
                0: {"size": 10 * GiB, "current_usage": 0, "current_pgs": 0, "future_usage": 0, "future_pgs": 0},
            },
            "pgs": {
                "1.0": {
                    "up": [coral.CRUSH_ITEM_NONE],
                    "acting": [coral.CRUSH_ITEM_NONE],
                    "state": ["active"],
                    "num_bytes": GiB,
                    "upmaps": [],
                }
            },
            "pools": {
                1: {"name": "rbd", "type": "replica", "crush_rule": 0, "pgs": 1, "size": 1}
            },
            "backfillfull_ratio": 0.9,
            "upmap_queue": {},
        }
        coral.calculate_usage(state, logger)
        assert state["osds"][0]["current_usage"] == 0
        assert state["osds"][0]["future_usage"] == 0


class TestQueueUpmapMappingRemoval:
    def test_removes_mapping_from_pg_upmaps(self, base_cluster_state, logger):
        coral.queue_upmap_mapping_removal(base_cluster_state, "1.0", (0, 1), logger)
        assert (0, 1) not in base_cluster_state["pgs"]["1.0"]["upmaps"]

    def test_adds_bytes_back_to_from_osd(self, base_cluster_state, logger):
        coral.queue_upmap_mapping_removal(base_cluster_state, "1.0", (0, 1), logger)
        assert base_cluster_state["osds"][0]["future_usage"] == GiB

    def test_subtracts_bytes_from_to_osd(self, base_cluster_state, logger):
        coral.queue_upmap_mapping_removal(base_cluster_state, "1.0", (0, 1), logger)
        assert base_cluster_state["osds"][1]["future_usage"] == 0

    def test_shifts_per_pool_pg_counts(self, base_cluster_state, logger):
        coral.queue_upmap_mapping_removal(base_cluster_state, "1.0", (0, 1), logger)
        assert base_cluster_state["osds"][0]["future_pgs_by_pool"][1] == 1
        assert base_cluster_state["osds"][1]["future_pgs_by_pool"][1] == 0

    def test_enqueues_pgid(self, base_cluster_state, logger):
        coral.queue_upmap_mapping_removal(base_cluster_state, "1.0", (0, 1), logger)
        assert "1.0" in base_cluster_state["upmap_queue"]

    def test_restores_from_osd_in_up_set(self, base_cluster_state, logger):
        coral.queue_upmap_mapping_removal(base_cluster_state, "1.0", (0, 1), logger)
        assert base_cluster_state["pgs"]["1.0"]["up"] == [0]

    def test_restores_from_osd_in_same_up_slot(self, logger):
        # EC shard position matters: from_osd must return to to_osd's slot.
        state = {
            "osds": {i: {"future_usage": 0, "future_pgs": 1, "future_pgs_by_pool": {1: 1}} for i in range(4)},
            "pgs": {"1.0": {"up": [2, 3, 1], "acting": [2, 3, 1], "num_bytes": 0, "upmaps": [(0, 3)]}},
            "pools": {1: {"type": "replica"}},
            "upmap_queue": {},
        }
        coral.queue_upmap_mapping_removal(state, "1.0", (0, 3), logger)
        assert state["pgs"]["1.0"]["up"] == [2, 0, 1]

    def test_ec_pool_shifts_per_shard_bytes_not_full_pg(self, logger):
        # EC pool with k=4: each OSD's shard is num_bytes / 4, not num_bytes.
        state = {
            "osds": {
                0: {"size": 10 * GiB, "future_usage": 0, "future_pgs": 0, "future_pgs_by_pool": {2: 0}},
                1: {"size": 10 * GiB, "future_usage": GiB, "future_pgs": 1, "future_pgs_by_pool": {2: 1}},
            },
            "pgs": {
                "2.0": {"up": [1], "acting": [0], "num_bytes": 4 * GiB, "upmaps": [(0, 1)]}
            },
            "pools": {
                2: {"name": "ecpool", "type": "erasure", "crush_rule": 0, "pgs": 1, "size": 6, "k": 4, "m": 2}
            },
            "upmap_queue": {},
        }
        coral.queue_upmap_mapping_removal(state, "2.0", (0, 1), logger)
        assert state["osds"][0]["future_usage"] == GiB  # 4 GiB / k=4
        assert state["osds"][1]["future_usage"] == 0


def make_state(targets, pgs, ins=None):
    """Single replicated pool 1, one host per OSD, counts filled in by calculate_usage().

    targets: {osd: (floor, ceil)}; pgs: {pgid: (up, upmap_items)}.
    """
    state = {
        "osds": {o: {"in": (ins or {}).get(o, 1), "size": 10 * GiB, "target_pgs_by_pool": {1: t}}
                 for o, t in targets.items()},
        "pgs": {pgid: {"up": list(up), "acting": list(up), "num_bytes": GiB, "upmaps": list(items)}
                for pgid, (up, items) in pgs.items()},
        "pools": {1: {"name": "p", "type": "replica", "crush_rule": 0, "pgs": len(pgs),
                      "size": len(next(iter(pgs.values()))[0])}},
        "crush_rules": {0: {"name": "r", "valid_osds": sorted(targets),
                            "steps": [{"op": "take", "item_name": "default"},
                                      {"op": "chooseleaf_firstn", "num": 0, "type": "host"},
                                      {"op": "emit"}]}},
        "osd_bucket_maps": {"host": {o: f"host{o}" for o in targets}},
        "upmap_queue": {},
    }
    coral.calculate_usage(state, MagicMock())
    return state


def pool_counts(state):
    return {o: state["osds"][o]["future_pgs_by_pool"].get(1, 0) for o in state["osds"]}


class TestByteBalancing:
    def test_extra_pg_goes_to_the_emptiest_osd(self, logger):
        # OSD 0 has one PG too many; OSDs 1 and 2 both have room for it.
        # OSD 1 is twice the size, so it's emptier in bytes and gets it.
        state = make_state({0: (1, 1), 1: (0, 1), 2: (0, 1)},
                           {"1.0": ([0], []), "1.1": ([0], [])})
        state["osds"][1]["size"] = 20 * GiB
        coral.balance_off_target_osds(state, logger)
        assert pool_counts(state) == {0: 1, 1: 1, 2: 0}

    def byte_state(self, used0, used1):
        # Both OSDs in range (2 and 1 PGs, target 1-2); used is raw usage
        state = make_state({0: (1, 2), 1: (1, 2)},
                           {"1.0": ([0], []), "1.1": ([0], []), "1.2": ([1], [])})
        state["osds"][0]["used"] = used0 * GiB
        state["osds"][1]["used"] = used1 * GiB
        return state

    def test_moves_a_shard_from_a_fuller_to_an_emptier_osd(self, logger):
        state = self.byte_state(5, 1)       # 50% vs 10%: 40% vs 20% after one move
        coral.balance_off_target_osds(state, logger)
        assert pool_counts(state) == {0: 1, 1: 2}

    def test_leaves_small_differences_alone(self, logger):
        state = self.byte_state(5.05, 5)    # 50.5% vs 50%: under BYTE_BALANCE_MIN_GAP
        coral.balance_off_target_osds(state, logger)
        assert pool_counts(state) == {0: 2, 1: 1}

    def test_never_overshoots(self, logger):
        state = self.byte_state(3, 2)       # 30% vs 20% would become 20% vs 30%
        coral.balance_off_target_osds(state, logger)
        assert pool_counts(state) == {0: 2, 1: 1}

    def test_pool_shard_bytes(self):
        state = make_state({0: (1, 1), 1: (1, 1)}, {"1.0": ([0, 1], []), "1.1": ([1, 0], [])})
        state["pools"][2] = {"type": "erasure", "k": 4, "pgs": 2, "size": 6, "crush_rule": 0}
        state["pgs"]["2.0"] = {"num_bytes": 8 * GiB}
        state["pgs"]["2.1"] = {"num_bytes": 0}
        assert coral.pool_shard_bytes(state) == {1: GiB, 2: GiB}


class TestRebuildUpmaps:
    def test_recovers_crush_placement_through_chained_items(self, logger):
        # CRUSH gave [2, 1, 0]; (2 -> 3) then (1 -> 2) turned it into [3, 2, 0].
        # Every OSD is in range without upmaps, so nothing is worth keeping.
        state = make_state({0: (1, 1), 1: (1, 1), 2: (1, 1), 3: (0, 1)},
                           {"1.0": ([3, 2, 0], [(2, 3), (1, 2)])})
        coral.rebuild_upmaps(state, logger)
        assert state["pgs"]["1.0"]["up"] == [2, 1, 0]
        assert state["pgs"]["1.0"]["upmaps"] == []
        assert state["upmap_queue"] == {"1.0": []}
        assert pool_counts(state) == {0: 1, 1: 1, 2: 1, 3: 0}

    def test_drops_item_ceph_never_applied(self, logger):
        # (1 -> 3) targets an out OSD, so Ceph skipped it: up is CRUSH's [0, 1].
        state = make_state({0: (1, 1), 1: (1, 1), 3: (0, 0)},
                           {"1.0": ([0, 1], [(1, 3)])}, ins={3: 0})
        coral.rebuild_upmaps(state, logger)
        assert state["pgs"]["1.0"]["up"] == [0, 1]
        assert state["pgs"]["1.0"]["upmaps"] == []
        assert pool_counts(state) == {0: 1, 1: 1, 3: 0}

    def test_keeps_helpful_upmap_and_does_not_resend_it(self, logger):
        # Without upmaps OSD 2 would be empty (under its floor of 1); the
        # existing (0 -> 2) fixes that, so it stays — and since the PG ends up
        # with exactly the items it already has, it isn't part of the plan.
        state = make_state({0: (1, 2), 1: (1, 2), 2: (1, 2)},
                           {"1.0": ([2, 1], [(0, 2)]), "1.1": ([0, 1], [])})
        coral.rebuild_upmaps(state, logger)
        assert state["pgs"]["1.0"]["upmaps"] == [(0, 2)]
        assert state["pgs"]["1.0"]["up"] == [2, 1]
        assert coral.build_upmap_plan(state) == {}

    def test_drops_upmap_that_would_leave_source_under_floor(self, logger):
        # OSD 0 needs both of its CRUSH PGs (floor 2), so (0 -> 2) is dropped
        # and PG 1.0 goes back to OSD 0.
        state = make_state({0: (2, 2), 1: (2, 2), 2: (0, 0)},
                           {"1.0": ([2, 1], [(0, 2)]), "1.1": ([0, 1], [])})
        coral.rebuild_upmaps(state, logger)
        assert state["pgs"]["1.0"]["upmaps"] == []
        assert state["pgs"]["1.0"]["up"] == [0, 1]
        assert state["upmap_queue"] == {"1.0": []}

    def test_does_not_keep_upmaps_moving_data_onto_and_off_one_osd(self, logger):
        # Existing upmaps (0 -> 2) on 1.0 and (2 -> 4) on 1.1 shuffle data
        # through OSD 2. The rebuild keeps (0 -> 2), refuses (2 -> 4), and the
        # balancer then fills OSD 4 by collapsing 1.0's chain into (0 -> 4).
        state = make_state({0: (0, 0), 1: (1, 1), 2: (1, 2), 3: (1, 1), 4: (1, 1)},
                           {"1.0": ([2, 1], [(0, 2)]), "1.1": ([4, 3], [(2, 4)])})
        coral.rebuild_upmaps(state, logger)
        assert state["pgs"]["1.0"]["upmaps"] == [(0, 2)]
        assert state["pgs"]["1.1"]["upmaps"] == []
        coral.balance_off_target_osds(state, logger)
        assert state["pgs"]["1.0"]["upmaps"] == [(0, 4)]
        assert state["pgs"]["1.1"]["upmaps"] == []
        assert pool_counts(state) == {0: 0, 1: 1, 2: 1, 3: 1, 4: 1}

    def test_balance_after_rebuild_sees_restored_up_set(self, logger):
        # PG 1.0's CRUSH set is [0, 2], redirected to [1, 2] by upmap (0 -> 1).
        # Keeping it would leave osd.0 under its floor, so it's dropped. The
        # balancer must then plan against up=[0, 2]; with a stale up=[1, 2] it
        # would queue a bogus (2 -> 0) that Ceph ignores because osd.0 is
        # already in the PG.
        osds = {i: {"in": 1, "crush_weight": 1.0} for i in range(3)}
        pgs = {
            "1.0": {"up": [1, 2], "acting": [1, 2], "num_bytes": 1, "upmaps": [(0, 1)]},
            "1.1": {"up": [1, 2], "acting": [1, 2], "num_bytes": 1, "upmaps": []},
            "1.2": {"up": [1, 2], "acting": [1, 2], "num_bytes": 1, "upmaps": []},
        }
        state = {
            "osds": osds,
            "pgs": pgs,
            "pools": {1: {"type": "replica", "crush_rule": 0, "pgs": 3, "size": 2}},
            "crush_rules": {0: {"steps": [{"op": "chooseleaf_firstn", "type": "host"}], "valid_osds": [0, 1, 2]}},
            "osd_bucket_maps": {"host": {0: "h0", 1: "h1", 2: "h2"}},
            "upmap_queue": {},
        }
        coral.calculate_pg_distribution(state, logger)
        coral.calculate_usage(state, logger)
        coral.rebuild_upmaps(state, logger)
        coral.balance_off_target_osds(state, logger)

        for pgid, pg in pgs.items():
            assert len(set(pg["up"])) == len(pg["up"]), pgid
            for from_osd, to_osd in pg["upmaps"]:
                assert from_osd != to_osd
        # Every OSD lands at its target of 2 PGs, and the model matches the
        # up sets the balancer left behind.
        for osd_id in osds:
            actual = sum(osd_id in pg["up"] for pg in pgs.values())
            assert osds[osd_id]["future_pgs_by_pool"][1] == actual == 2


class TestQueueUpmapMappingAddition:
    def test_appends_mapping_to_pg_upmaps(self, balance_cluster_state, logger):
        coral.queue_upmap_mapping_addition(balance_cluster_state, "1.0", (0, 2), logger)
        assert (0, 2) in balance_cluster_state["pgs"]["1.0"]["upmaps"]

    def test_replaces_from_osd_in_up_set(self, balance_cluster_state, logger):
        coral.queue_upmap_mapping_addition(balance_cluster_state, "1.0", (0, 2), logger)
        assert balance_cluster_state["pgs"]["1.0"]["up"] == [2, 1]

    def test_shifts_byte_counters(self, balance_cluster_state, logger):
        coral.queue_upmap_mapping_addition(balance_cluster_state, "1.0", (0, 2), logger)
        assert balance_cluster_state["osds"][0]["future_usage"] == 0
        assert balance_cluster_state["osds"][2]["future_usage"] == GiB

    def test_shifts_pg_count_counters(self, balance_cluster_state, logger):
        coral.queue_upmap_mapping_addition(balance_cluster_state, "1.0", (0, 2), logger)
        assert balance_cluster_state["osds"][0]["future_pgs"] == 0
        assert balance_cluster_state["osds"][2]["future_pgs"] == 1

    def test_shifts_per_pool_pg_counts(self, balance_cluster_state, logger):
        coral.queue_upmap_mapping_addition(balance_cluster_state, "1.0", (0, 2), logger)
        assert balance_cluster_state["osds"][0]["future_pgs_by_pool"][1] == 0
        assert balance_cluster_state["osds"][2]["future_pgs_by_pool"][1] == 1

    def test_enqueues_pgid(self, balance_cluster_state, logger):
        coral.queue_upmap_mapping_addition(balance_cluster_state, "1.0", (0, 2), logger)
        assert "1.0" in balance_cluster_state["upmap_queue"]

    def test_ec_pool_shifts_per_shard_bytes_not_full_pg(self, logger):
        # EC pool with k=4: each OSD's shard is num_bytes / 4, not num_bytes.
        state = {
            "osds": {
                0: {"size": 10 * GiB, "future_usage": GiB, "future_pgs": 1, "future_pgs_by_pool": {2: 1}},
                1: {"size": 10 * GiB, "future_usage": 0, "future_pgs": 0, "future_pgs_by_pool": {2: 0}},
            },
            "pgs": {
                "2.0": {"up": [0], "acting": [0], "num_bytes": 4 * GiB, "upmaps": []}
            },
            "pools": {
                2: {"name": "ecpool", "type": "erasure", "crush_rule": 0, "pgs": 1, "size": 6, "k": 4, "m": 2}
            },
            "upmap_queue": {},
        }
        coral.queue_upmap_mapping_addition(state, "2.0", (0, 1), logger)
        assert state["osds"][0]["future_usage"] == 0
        assert state["osds"][1]["future_usage"] == GiB  # 4 GiB / k=4

    def test_collapses_chain_when_from_osd_is_existing_destination(self, balance_cluster_state, logger):
        # Existing upmap (1, 0) redirects to OSD 0. Adding (0, 2) on the same
        # PG would produce the invalid set [(1, 0), (0, 2)] — OSD 0 is both a
        # destination and a source. The helper must collapse the chain into
        # the single upmap (1, 2).
        balance_cluster_state["pgs"]["1.0"]["upmaps"] = [(1, 0)]
        coral.queue_upmap_mapping_addition(balance_cluster_state, "1.0", (0, 2), logger)
        assert balance_cluster_state["pgs"]["1.0"]["upmaps"] == [(1, 2)]

    def test_collapses_chain_to_noop_when_round_trip(self, balance_cluster_state, logger):
        # Chain 2 -> 0 -> 2 round-trips; the upmap should be dropped entirely
        # rather than written as the self-loop (2, 2).
        balance_cluster_state["pgs"]["1.0"]["upmaps"] = [(2, 0)]
        coral.queue_upmap_mapping_addition(balance_cluster_state, "1.0", (0, 2), logger)
        assert balance_cluster_state["pgs"]["1.0"]["upmaps"] == []

    def test_unrelated_existing_upmaps_are_preserved(self, balance_cluster_state, logger):
        # An existing upmap whose destination is NOT the new from_osd should
        # remain untouched alongside the newly appended mapping.
        balance_cluster_state["pgs"]["1.0"]["upmaps"] = [(1, 99)]
        coral.queue_upmap_mapping_addition(balance_cluster_state, "1.0", (0, 2), logger)
        assert (1, 99) in balance_cluster_state["pgs"]["1.0"]["upmaps"]
        assert (0, 2) in balance_cluster_state["pgs"]["1.0"]["upmaps"]


class TestBalanceOffTargetOsds:
    def test_queues_upmap_when_osd_over_and_destination_available(self, balance_cluster_state, logger):
        coral.balance_off_target_osds(balance_cluster_state, logger)
        assert balance_cluster_state["upmap_queue"]["1.0"] == [(0, 2)]

    def test_updates_counters_after_move(self, balance_cluster_state, logger):
        coral.balance_off_target_osds(balance_cluster_state, logger)
        assert balance_cluster_state["osds"][0]["future_pgs_by_pool"][1] == 0
        assert balance_cluster_state["osds"][2]["future_pgs_by_pool"][1] == 1

    def test_no_op_when_all_osds_on_target(self, balance_cluster_state, logger):
        # Widen OSD 0's ceil so its count of 1 is on-target
        balance_cluster_state["osds"][0]["target_pgs_by_pool"][1] = (0, 1)
        balance_cluster_state["osds"][2]["target_pgs_by_pool"][1] = (0, 0)
        coral.balance_off_target_osds(balance_cluster_state, logger)
        assert balance_cluster_state["upmap_queue"] == {}

    def test_no_op_when_no_under_target_osd(self, balance_cluster_state, logger):
        balance_cluster_state["osds"][2]["target_pgs_by_pool"][1] = (0, 0)
        coral.balance_off_target_osds(balance_cluster_state, logger)
        assert balance_cluster_state["upmap_queue"] == {}

    def test_skips_destination_in_same_failure_domain(self, balance_cluster_state, logger):
        # Put OSD 2 in host1 — same bucket as OSD 1, which is in the up set
        balance_cluster_state["osd_bucket_maps"]["host"][2] = "host1"
        coral.balance_off_target_osds(balance_cluster_state, logger)
        assert balance_cluster_state["upmap_queue"] == {}

    def test_skips_destination_outside_valid_osds(self, balance_cluster_state, logger):
        balance_cluster_state["crush_rules"][0]["valid_osds"] = [0, 1]
        # OSD 2 still has a target entry but the rule rejects it
        coral.balance_off_target_osds(balance_cluster_state, logger)
        assert balance_cluster_state["upmap_queue"] == {}

    def test_skips_destination_already_in_up_set(self, balance_cluster_state, logger):
        # Make OSD 1 under-target and OSD 2 over-target; OSD 1 is already in the
        # PG's up set so it cannot receive the upmap, and no other candidate
        # exists — function should make no move.
        balance_cluster_state["osds"][1]["target_pgs_by_pool"][1] = (2, 2)
        balance_cluster_state["osds"][1]["future_pgs_by_pool"][1] = 1  # below floor
        balance_cluster_state["osds"][2]["target_pgs_by_pool"][1] = (0, 0)
        balance_cluster_state["osds"][2]["future_pgs_by_pool"][1] = 1  # above ceil (synthetic)
        coral.balance_off_target_osds(balance_cluster_state, logger)
        assert balance_cluster_state["upmap_queue"] == {}

    def test_terminates_when_no_valid_move_exists(self, balance_cluster_state, logger):
        # Force OSD 0 over and OSD 2 under, but block OSD 2 via failure domain.
        # If the function failed to terminate it would hang the test runner.
        balance_cluster_state["osd_bucket_maps"]["host"][2] = "host1"
        coral.balance_off_target_osds(balance_cluster_state, logger)
        assert balance_cluster_state["upmap_queue"] == {}

    def test_drained_osd_hands_off_through_at_ceil_osd(self, balance_cluster_state, logger):
        # OSD 0 is being drained (target (0, 0)) and holds a replica of PG 1.0.
        # The only OSD with room below its ceil (3) shares host1 with OSD 1,
        # which holds the PG's other replica, so a direct move is blocked.
        # OSD 2 is at its ceil but on a free host: the PG has to go there, and
        # then OSD 2 (now over-ceil) passes PG 1.1 on to OSD 3. Without the
        # drain fallback the balancer stops and OSD 0 keeps its PG.
        state = balance_cluster_state

        def osd(count, target):
            return {"size": 10 * GiB, "current_usage": count * GiB, "current_pgs": count,
                    "current_pgs_by_pool": {1: count}, "future_usage": count * GiB,
                    "future_pgs": count, "future_pgs_by_pool": {1: count},
                    "target_pgs_by_pool": {1: target}}

        state["osds"] = {0: osd(1, (0, 0)), 1: osd(1, (1, 1)), 2: osd(1, (1, 1)),
                         3: osd(0, (1, 1)), 4: osd(1, (1, 1))}
        state["pgs"] = {
            "1.0": {"up": [0, 1], "acting": [0, 1], "state": ["active", "clean"], "num_bytes": GiB, "upmaps": []},
            "1.1": {"up": [2, 4], "acting": [2, 4], "state": ["active", "clean"], "num_bytes": GiB, "upmaps": []},
        }
        state["pools"][1]["pgs"] = 2
        state["crush_rules"][0]["valid_osds"] = [0, 1, 2, 3, 4]
        state["osd_bucket_maps"]["host"] = {0: "host0", 1: "host1", 2: "host2", 3: "host1", 4: "host4"}

        coral.balance_off_target_osds(state, logger)

        assert state["upmap_queue"] == {"1.0": [(0, 2)], "1.1": [(2, 3)]}
        assert {o: state["osds"][o]["future_pgs_by_pool"][1] for o in state["osds"]} == \
            {0: 0, 1: 1, 2: 1, 3: 1, 4: 1}

    def test_drain_fallback_leaves_pg_when_every_destination_is_blocked(self, balance_cluster_state, logger):
        # Same drained OSD 0, but the only other OSDs share host1 with OSD 1 —
        # there's nowhere legal to put the replica, so nothing is queued.
        state = balance_cluster_state
        state["osds"][2]["future_pgs_by_pool"][1] = 1
        state["osds"][2]["future_pgs"] = 1
        state["osd_bucket_maps"]["host"][2] = "host1"
        coral.balance_off_target_osds(state, logger)
        assert state["upmap_queue"] == {}
        assert state["osds"][0]["future_pgs_by_pool"][1] == 1

    def test_pool_with_osd_failure_domain_can_balance(self, balance_cluster_state, logger):
        # Pool's CRUSH rule has an OSD-level failure domain. Two OSDs sharing
        # a host is fine — every OSD is its own bucket. Without the fix in
        # get_osd_bucket_maps, the bucket_map would be empty and every
        # candidate destination would be rejected as a failure-domain collision.
        balance_cluster_state["crush_rules"][0]["steps"] = [
            {"op": "take", "item_name": "default"},
            {"op": "chooseleaf_firstn", "num": 0, "type": "osd"},
            {"op": "emit"},
        ]
        balance_cluster_state["osd_bucket_maps"] = {
            "osd": {0: "osd.0", 1: "osd.1", 2: "osd.2"},
        }
        # Put OSDs 1 and 2 in the same host to prove the host-level domain
        # would have blocked this move — the osd-level domain shouldn't.
        coral.balance_off_target_osds(balance_cluster_state, logger)
        assert balance_cluster_state["upmap_queue"]["1.0"] == [(0, 2)]

    def test_at_ceil_osd_donates_to_under_target_recipient(self, balance_cluster_state, logger):
        # No OSD is over its ceil. OSD 0 is at-ceil (count=1, target (0,1))
        # with a PG to spare since count > floor. OSD 1 is at-floor (count=1,
        # target (1,2)) so it cannot donate. OSD 2 is under (count=0, target
        # (1,1)). The function must treat at-ceil OSDs as donors when their
        # count is strictly above floor — without that, no donor is found and
        # the under-target OSD never receives a PG.
        balance_cluster_state["osds"][0]["target_pgs_by_pool"][1] = (0, 1)  # count=1, at ceil → donor
        balance_cluster_state["osds"][1]["target_pgs_by_pool"][1] = (1, 2)  # count=1, at floor → NOT donor
        balance_cluster_state["osds"][2]["target_pgs_by_pool"][1] = (1, 1)  # count=0, under   → recipient
        coral.balance_off_target_osds(balance_cluster_state, logger)
        assert balance_cluster_state["upmap_queue"]["1.0"] == [(0, 2)]
        assert balance_cluster_state["osds"][0]["future_pgs_by_pool"][1] == 0
        assert balance_cluster_state["osds"][2]["future_pgs_by_pool"][1] == 1

    def test_over_ceil_osd_donates_to_at_floor_recipient(self, balance_cluster_state, logger):
        # OSD 0 is OVER ceil (count=2, target (0,1)). OSD 1 is at-floor (count=1,
        # target (1,2)) so it's NOT under-floor, but receiving a PG keeps it at
        # ceil. With the old recipient criterion (count < floor), no recipient
        # would be found and the over-ceil OSD would stay over. The function
        # must allow at-floor (room below ceil) recipients when the donor is
        # itself over-ceil.
        balance_cluster_state["osds"][0]["target_pgs_by_pool"][1] = (0, 1)
        balance_cluster_state["osds"][0]["future_pgs_by_pool"][1] = 2  # over ceil
        balance_cluster_state["osds"][1]["target_pgs_by_pool"][1] = (1, 2)
        balance_cluster_state["osds"][1]["future_pgs_by_pool"][1] = 1  # at floor, room below ceil
        balance_cluster_state["osds"][2]["target_pgs_by_pool"][1] = (0, 0)  # zero target — not a recipient
        # OSD 1 is already in pg.up so move from 0 must land on a different OSD.
        # Adjust the PG so OSD 2 is the only valid destination.
        balance_cluster_state["pgs"]["1.0"]["up"] = [0]
        balance_cluster_state["osds"][2]["target_pgs_by_pool"][1] = (1, 2)  # now a valid recipient (room=2)
        balance_cluster_state["osds"][2]["future_pgs_by_pool"][1] = 1       # at floor

        coral.balance_off_target_osds(balance_cluster_state, logger)
        # Move from over-ceil OSD 0 to at-floor OSD 2 (donor IS over, so the
        # at-floor recipient is allowed).
        assert "1.0" in balance_cluster_state["upmap_queue"]
        assert balance_cluster_state["osds"][0]["future_pgs_by_pool"][1] == 1
        assert balance_cluster_state["osds"][2]["future_pgs_by_pool"][1] == 2

    def test_does_not_shuffle_when_everyone_in_range(self, balance_cluster_state, logger):
        # Both endpoints in range (floor <= count <= ceil) should NOT trigger a
        # move — that would just churn upmaps. OSD 0 at-ceil (count=1, (0,1))
        # and OSD 2 at-floor (count=0, (0,1)) are both in range; no over-ceil
        # and no under-floor OSD exists, so we should make zero moves.
        balance_cluster_state["osds"][0]["target_pgs_by_pool"][1] = (0, 1)
        balance_cluster_state["osds"][1]["target_pgs_by_pool"][1] = (0, 1)
        balance_cluster_state["osds"][2]["target_pgs_by_pool"][1] = (0, 1)
        coral.balance_off_target_osds(balance_cluster_state, logger)
        assert balance_cluster_state["upmap_queue"] == {}

    def test_falls_back_to_next_over_target_osd_when_top_cannot_move(self, logger):
        # OSD 0 is the most over-target (excess 2) but its only PG (1.0) can't
        # move to OSD 2 — OSD 2 shares OSD 1's bucket, blocking the placement.
        # OSD 3 is also over (excess 1); its PG 1.1 has a valid destination on
        # OSD 2. The function must try OSD 3 as a source after OSD 0 fails.
        state = {
            "osds": {
                osd_id: {
                    "size": 10 * GiB,
                    "current_usage": 0, "current_pgs": 0, "current_pgs_by_pool": {1: 0},
                    "future_usage": 0, "future_pgs": 0, "future_pgs_by_pool": {1: 0},
                    "target_pgs_by_pool": {1: (0, 0)},
                } for osd_id in (0, 1, 2, 3, 4)
            },
            "pgs": {
                "1.0": {"up": [0, 1], "acting": [0, 1], "state": ["active"], "num_bytes": GiB, "upmaps": []},
                "1.1": {"up": [3, 4], "acting": [3, 4], "state": ["active"], "num_bytes": GiB, "upmaps": []},
            },
            "pools": {1: {"name": "rbd", "type": "replica", "crush_rule": 0, "pgs": 2, "size": 2}},
            "crush_rules": {0: {
                "name": "r", "valid_osds": [0, 1, 2, 3, 4],
                "steps": [{"op": "take", "item_name": "default"},
                          {"op": "chooseleaf_firstn", "num": 0, "type": "host"},
                          {"op": "emit"}],
            }},
            "osd_bucket_maps": {"host": {
                0: "host0", 1: "host1", 2: "host1",  # OSD 2 shares OSD 1's host -> blocks PG 1.0
                3: "host2", 4: "host3",
            }},
            "upmap_queue": {},
        }
        # OSD 0 is most-over (synthetic count=3 vs target (1, 1)); OSDs 1, 3, 4 each have one PG;
        # OSD 2 is under by 1. The first iteration tries OSD 0, fails, must try OSD 3.
        # OSD 0's target is non-zero so it isn't a drained OSD — otherwise the
        # drain fallback (drain_to_at_ceil_osd) would legitimately move 1.0 to OSD 4.
        state["osds"][0]["target_pgs_by_pool"][1] = (1, 1)
        state["osds"][0]["future_pgs_by_pool"][1] = 3
        state["osds"][1]["target_pgs_by_pool"][1] = (1, 1)
        state["osds"][1]["future_pgs_by_pool"][1] = 1
        state["osds"][3]["future_pgs_by_pool"][1] = 1
        state["osds"][4]["target_pgs_by_pool"][1] = (1, 1)
        state["osds"][4]["future_pgs_by_pool"][1] = 1
        state["osds"][2]["target_pgs_by_pool"][1] = (1, 1)

        coral.balance_off_target_osds(state, logger)
        assert "1.1" in state["upmap_queue"]
        assert state["upmap_queue"]["1.1"] == [(3, 2)]
        assert "1.0" not in state["upmap_queue"]


class TestSendUpmapItems:
    @staticmethod
    def _mock_cluster(ret=0):
        cluster = MagicMock()
        cluster.mon_command.return_value = (ret, b'', 'error' if ret else '')
        return cluster

    def test_pg_upmap_items_command_sends_integer_ids(self, logger):
        cluster = self._mock_cluster()
        assert coral.send_upmap_items(cluster, "1.0", [(0, 1)], False, logger)
        cmd = json.loads(cluster.mon_command.call_args.args[0])
        assert cmd == {"prefix": "osd pg-upmap-items", "pgid": "1.0", "id": [0, 1], "format": "json"}
        assert all(isinstance(i, int) for i in cmd["id"])

    def test_rm_pg_upmap_items_command_for_empty_mapping(self, logger):
        cluster = self._mock_cluster()
        coral.send_upmap_items(cluster, "1.0", [], False, logger)
        cmd = json.loads(cluster.mon_command.call_args.args[0])
        assert cmd == {"prefix": "osd rm-pg-upmap-items", "pgid": "1.0", "format": "json"}

    def test_dryrun_prints_string_form(self, logger, capsys):
        cluster = self._mock_cluster()
        coral.send_upmap_items(cluster, "1.0", [(0, 1), (2, 3)], True, logger)
        assert "ceph osd pg-upmap-items 1.0 0 1 2 3" in capsys.readouterr().out
        cluster.mon_command.assert_not_called()

    def test_reports_failure(self, logger):
        assert not coral.send_upmap_items(self._mock_cluster(ret=-22), "1.0", [(0, 1)], False, logger)
        logger.error.assert_called_once()


class TestSendUpmapBatch:
    @pytest.fixture(autouse=True)
    def parallel(self, monkeypatch):
        monkeypatch.setattr(coral, "SEND_CONCURRENCY", 4)

    CHANGES = {"1.0": [(0, 1)], "1.1": [(2, 3)], "1.2": [], "1.3": [(4, 5), (6, 7)]}

    def test_sends_every_change_once(self, logger):
        cluster = MagicMock()
        cluster.mon_command.return_value = (0, b'', '')
        assert coral.send_upmap_batch(cluster, self.CHANGES, False, logger) == set(self.CHANGES)
        cmds = {json.loads(c.args[0])["pgid"]: json.loads(c.args[0]) for c in cluster.mon_command.call_args_list}
        assert len(cluster.mon_command.call_args_list) == len(self.CHANGES)
        assert cmds["1.3"]["id"] == [4, 5, 6, 7]
        assert cmds["1.2"]["prefix"] == "osd rm-pg-upmap-items"

    def test_leaves_out_refused_changes(self, logger):
        cluster = MagicMock()
        cluster.mon_command.side_effect = lambda cmd, inbuf, timeout=5: (
            (-22, b'', 'no') if json.loads(cmd)["pgid"] == "1.1" else (0, b'', ''))
        assert coral.send_upmap_batch(cluster, self.CHANGES, False, logger) == {"1.0", "1.2", "1.3"}

    def test_commands_overlap(self, logger):
        # Two calls must be in flight together for the barrier to release
        barrier = threading.Barrier(2, timeout=5)
        cluster = MagicMock()

        def mon_command(cmd, inbuf, timeout=5):
            barrier.wait()
            return 0, b'', ''
        cluster.mon_command.side_effect = mon_command
        changes = {"1.0": [(0, 1)], "1.1": [(2, 3)]}
        assert coral.send_upmap_batch(cluster, changes, False, logger) == set(changes)

    def test_dryrun_prints_in_order(self, logger, capsys):
        cluster = MagicMock()
        assert coral.send_upmap_batch(cluster, self.CHANGES, True, logger) == set(self.CHANGES)
        out = capsys.readouterr().out.splitlines()
        assert [line.split()[3] for line in out] == list(self.CHANGES)
        cluster.mon_command.assert_not_called()

    def test_exception_propagates(self, logger):
        cluster = MagicMock()
        cluster.mon_command.side_effect = RuntimeError("mon gone")
        with pytest.raises(RuntimeError):
            coral.send_upmap_batch(cluster, self.CHANGES, False, logger)


def all_in(osd_id):
    return True


class TestUpmapItemHelpers:
    def test_apply_matches_ceph_rules(self):
        # (5 -> 6) skipped: 6 is already in the set; (9 -> 7) skipped: 9 isn't
        assert coral.apply_upmap_items([1, 2, 6], [(1, 3), (5, 6), (9, 7)], all_in) == [3, 2, 6]
        # target marked out: skipped
        assert coral.apply_upmap_items([1, 2], [(1, 3)], lambda o: o != 3) == [1, 2]

    def test_unapply_reverses_a_chain(self):
        # CRUSH [2, 1, 0] -> (2 -> 3) -> [3, 1, 0] -> (1 -> 2) -> [3, 2, 0]
        assert coral.unapply_upmap_items([3, 2, 0], [(2, 3), (1, 2)], all_in) == [2, 1, 0]

    def test_items_for_up_orders_items_so_each_applies(self):
        # Position 1 needs 0 (CRUSH's OSD at position 0), so position 0 must move first
        items = coral.items_for_up([0, 1], [5, 0], all_in)
        assert items == [(0, 5), (1, 0)]
        assert coral.apply_upmap_items([0, 1], items, all_in) == [5, 0]

    def test_items_for_up_refuses_a_swap(self):
        assert coral.items_for_up([0, 1], [1, 0], all_in) is None

    def test_next_step_changes_one_shard(self):
        # 3-shard EC PG moving every shard: the first step moves only shard 0
        raw, target = [0, 1, 2], [3, 4, 5]
        items = coral.next_upmap_step(raw, [0, 1, 2], target, all_in)
        assert coral.apply_upmap_items(raw, items, all_in) == [3, 1, 2]

    def test_next_step_waits_for_position_holding_its_target(self):
        # Target puts OSD 1 at position 0, but OSD 1 is still at position 1
        # (moving to 4): position 1 has to go first.
        raw = [0, 1, 2]
        items = coral.next_upmap_step(raw, [0, 1, 2], [1, 4, 2], all_in)
        assert coral.apply_upmap_items(raw, items, all_in) == [0, 4, 2]

    def test_align_replicas_keeps_staying_osds_in_their_slots(self):
        # OSD 271 stays (moving slots would cost a copy off and back on); 20 -> 951
        assert coral.align_replicas([20, 271], [271, 951]) == [951, 271]
        assert coral.align_replicas([1, 2, 3], [3, 4, 1]) == [1, 4, 3]

    def test_replicated_plan_target_is_aligned(self, logger):
        state = make_state({0: (1, 1), 1: (1, 1), 2: (1, 1)}, {"1.0": ([0, 1], [])})
        pg = state["pgs"]["1.0"]
        pg["original_up"], pg["original_upmaps"] = [0, 1], []
        pg["up"], pg["upmaps"] = [1, 2], [(0, 1), (1, 2)]    # planned: same members as [2, 1]
        plan = coral.build_upmap_plan(state)
        assert plan == {"1.0": [2, 1]}
        assert coral.next_upmap_step([0, 1], [0, 1], plan["1.0"], all_in) == [(0, 2)]

    # An EC 4+3 PG with failure domain cage: shard 2 goes from OSD 0 (cage-a1)
    # to OSD 10 (cage-b1) and shard 4 from OSD 4 (cage-b1) to OSD 5 (cage-a1).
    # Either alone puts two shards in one cage, and the mon then cancels every
    # upmap item of the PG.
    CAGE = {1: "cage-a2", 15: "cage-e2", 0: "cage-a1", 8: "cage-b2", 4: "cage-b1", 21: "cage-c1",
            2: "cage-d1", 10: "cage-b1", 5: "cage-a1", 9: "cage-c2", 22: "cage-f1"}

    def test_next_step_keeps_failure_domains_distinct(self):
        raw, current, target = [9, 15, 10, 8, 22, 21, 2], [1, 15, 0, 8, 4, 21, 2], [1, 15, 10, 8, 5, 21, 2]
        # without failure domains the step drops (10 -> 0) alone: two shards in cage-b1
        unsafe = coral.apply_upmap_items(raw, coral.next_upmap_step(raw, current, target, all_in), all_in)
        assert coral.failure_domain_conflicts(unsafe, self.CAGE.get) == 1
        # with them, both shards change together
        items = coral.next_upmap_step(raw, current, target, all_in, bucket_of=self.CAGE.get)
        assert sorted(items) == [(9, 1), (22, 5)]
        assert coral.apply_upmap_items(raw, items, all_in) == target

    def test_next_step_prefers_a_valid_single_shard_over_the_fullest(self):
        # Moving the fullest shard (OSD 0 -> 3) first would share bucket B with
        # OSD 1; moving OSD 1 -> 4 first is valid, so that goes first.
        buckets = {0: "A", 1: "B", 2: "C", 3: "B", 4: "D"}.get
        raw = [0, 1, 2]
        items = coral.next_upmap_step(raw, [0, 1, 2], [3, 4, 2], all_in, utilization={0: 0.9}, bucket_of=buckets)
        assert coral.apply_upmap_items(raw, items, all_in) == [0, 4, 2]

    def test_round_uses_pool_failure_domains(self, logger):
        cluster = MagicMock()
        cluster.mon_command.return_value = (0, b'', '')
        pgs = {"25.6f": stepping_pg([1, 15, 0, 8, 4, 21, 2], upmaps=[(9, 1), (10, 0), (22, 4)])}
        coral.apply_upmap_round(cluster, {"25.6f": [1, 15, 10, 8, 5, 21, 2]}, pgs, all_in, False, logger,
                                failure_domains={25: self.CAGE})
        assert json.loads(cluster.mon_command.call_args.args[0])["id"] == [9, 1, 22, 5]

    def test_next_step_can_restore_crush_placement(self):
        # Dropping an item is a single-shard step too
        raw = [0, 1]
        items = coral.next_upmap_step(raw, [5, 6], [0, 6], all_in)
        assert items == [(1, 6)]

    # Three shards trading racks in a cycle: shard 0 moves into rack B (which
    # shard 1 is leaving), shard 1 into C (shard 2) and shard 2 into A (shard
    # 0). No shard can move alone. Rack D is free.
    RACK = {0: "A", 1: "B", 2: "C", 3: "B", 4: "C", 5: "A", 6: "D", 7: "D"}
    CYCLE_TARGET = [3, 4, 5]

    def walk(self, raw, target, **kwargs):
        """Step from raw to target; return the up sets visited."""
        ups, items = [list(raw)], []
        while ups[-1] != target:
            items = coral.next_upmap_step(raw, ups[-1], target, all_in, bucket_of=self.RACK.get, **kwargs)
            ups.append(coral.apply_upmap_items(raw, items, all_in))
            assert len(ups) < 10
        return ups

    def test_cycle_hops_one_shard_through_a_free_domain(self):
        spares = {"A": [5], "B": [3], "C": [4], "D": [6, 7]}
        ups = self.walk([0, 1, 2], self.CYCLE_TARGET, spares=spares, spare_rank=lambda o: -o)
        # one shard at a time, four moves instead of three, every step valid
        for before, after in zip(ups, ups[1:]):
            assert sum(a != b for a, b in zip(before, after)) == 1
            assert coral.failure_domain_conflicts(after, self.RACK.get) == 0
        assert len(ups) == 5
        assert 7 in ups[1]      # spare_rank picks the temporary home

    def test_cycle_without_a_free_domain_moves_together(self):
        # without spares, or with spares only in racks the PG uses or wants
        for spares in (None, {"A": [5], "B": [3], "C": [4]}):
            ups = self.walk([0, 1, 2], self.CYCLE_TARGET, spares=spares, spare_rank=lambda o: o)
            assert ups == [[0, 1, 2], self.CYCLE_TARGET]

    def test_round_spreads_hops_and_avoids_nearfull_spares(self, logger):
        cluster = MagicMock()
        cluster.mon_command.return_value = (0, b'', '')
        rack = {**self.RACK, 8: "D"}
        pgs = {"1.0": stepping_pg([0, 1, 2]), "1.1": stepping_pg([0, 1, 2])}
        plan = {pgid: self.CYCLE_TARGET for pgid in pgs}
        coral.apply_upmap_round(cluster, plan, pgs, all_in, False, logger,
                                utilization={6: 0.9, 7: 0.1, 8: 0.2}, nearfull_ratio=0.85,
                                failure_domains={1: rack}, spare_osds={1: [6, 7, 8]})
        homes = [set(json.loads(c.args[0])["id"]) & {6, 7, 8} for c in cluster.mon_command.call_args_list]
        assert homes == [{7}, {8}]


def stepping_pg(up, acting=None, state="active+clean", upmaps=()):
    return {"up": list(up), "acting": list(acting if acting is not None else up),
            "state": state.split("+"), "upmaps": list(upmaps), "num_bytes": GiB}


class TestApplyUpmapRound:
    def test_one_shard_per_settled_pg(self, logger):
        cluster = MagicMock()
        cluster.mon_command.return_value = (0, b'', '')
        pgs = {
            "1.0": stepping_pg([0, 1, 2]),
            "1.1": stepping_pg([0, 1, 2], acting=[0, 1, 9], state="active+remapped+backfilling"),
            "1.2": stepping_pg([0, 1, 2], state="active+clean+remapped"),
            "1.3": stepping_pg([3, 4, 5], upmaps=[(0, 3), (1, 4), (2, 5)]),   # already there
        }
        plan = {pgid: [3, 4, 5] for pgid in pgs}
        started, remaining = coral.apply_upmap_round(cluster, plan, pgs, all_in, False, logger)
        assert (started, remaining) == (1, 3)
        cmd = json.loads(cluster.mon_command.call_args.args[0])
        assert cmd["pgid"] == "1.0" and cmd["id"] == [0, 3]

    def test_drops_dead_items_once_placement_is_right(self, logger):
        cluster = MagicMock()
        cluster.mon_command.return_value = (0, b'', '')
        # (7 -> 8) never applied (7 isn't in the PG); placement already matches
        pgs = {"1.0": stepping_pg([3, 1], upmaps=[(0, 3), (7, 8)])}
        started, remaining = coral.apply_upmap_round(cluster, {"1.0": [3, 1]}, pgs, all_in, False, logger)
        assert (started, remaining) == (1, 1)
        assert json.loads(cluster.mon_command.call_args.args[0])["id"] == [0, 3]

    def test_parallel_sends_match_serial(self, logger, monkeypatch):
        def run(concurrency):
            monkeypatch.setattr(coral, "SEND_CONCURRENCY", concurrency)
            cluster = MagicMock()
            cluster.mon_command.side_effect = lambda cmd, inbuf, timeout=5: (
                (-22, b'', 'no') if json.loads(cmd)["pgid"] == "1.4" else (0, b'', ''))
            # each PG has its own primary; osd 99 has room for only two backfills
            pgs = {f"1.{i}": stepping_pg([10 * i, 10 * i + 1]) for i in range(6)}
            plan = {f"1.{i}": [10 * i, 99 if i < 4 else 10 * i + 5] for i in range(6)}
            limits = {99: 2}    # the rest default to 1
            result = coral.apply_upmap_round(cluster, plan, pgs, all_in, False, logger, max_backfills=limits)
            sent = sorted(json.loads(c.args[0])["pgid"] for c in cluster.mon_command.call_args_list)
            return result, sent

        serial = run(1)
        assert serial == ((3, 6), ["1.0", "1.1", "1.4", "1.5"])
        assert run(4) == serial


class TestFullnessPriority:
    def test_osd_info_records_raw_usage(self, logger):
        pg_dump = {"pg_map": {**PG_DUMP["pg_map"],
                              "osd_stats": [{"osd": 0, "kb": 100, "kb_used": 40}, {"osd": 1, "kb": 100}]}}
        result = coral.parse_osd_info(OSD_DUMP, CRUSH_TREE, pg_dump)
        assert result[0]["used"] == 40 * 1024
        assert "used" not in result[1]    # not reported: projections fall back to planned data

    def test_nearfull_ratio_from_osd_dump_or_default(self, logger):
        assert coral.parse_nearfull_ratio({**OSD_DUMP, "nearfull_ratio": 0.8}, logger) == 0.8
        assert coral.parse_nearfull_ratio(OSD_DUMP, logger) == 0.85

    def test_osd_utilization(self):
        pg_dump = {"pg_map": {"osd_stats": [{"osd": 0, "kb": 200, "kb_used": 50}, {"osd": 1, "kb": 0}]}}
        assert coral.osd_utilization(pg_dump) == {0: 0.25}

    def test_balance_skips_recipient_that_would_pass_backfillfull(self, balance_cluster_state, logger):
        # OSD 2 is the only recipient, but another 1 GiB would take it past
        # 90% of 10 GiB. (OSD 0's target is 0, but the drain fallback can't use
        # OSD 2 either, and OSD 1 is already in the PG.)
        balance_cluster_state["osds"][2]["future_usage"] = int(8.5 * GiB)
        coral.balance_off_target_osds(balance_cluster_state, logger)
        assert balance_cluster_state["upmap_queue"] == {}

    def test_backfillfull_projection_uses_raw_usage(self, balance_cluster_state):
        osd = balance_cluster_state["osds"][2]
        assert coral.fits_below_backfillfull(balance_cluster_state, 2, "1.0")
        # 8.5 GiB already used on disk (overhead, omap, ...), nothing planned yet
        osd["used"] = int(8.5 * GiB)
        assert not coral.fits_below_backfillfull(balance_cluster_state, 2, "1.0")

    def test_rebuild_does_not_keep_upmap_onto_backfillfull_osd(self, logger):
        # Same as test_keeps_helpful_upmap_and_does_not_resend_it, but OSD 2
        # is nearly full on disk, so (0 -> 2) is dropped.
        state = make_state({0: (1, 2), 1: (1, 2), 2: (1, 2)},
                           {"1.0": ([2, 1], [(0, 2)]), "1.1": ([0, 1], [])})
        state["backfillfull_ratio"] = 0.9
        for osd in state["osds"].values():
            osd["used"] = GiB
        state["osds"][2]["used"] = int(9.5 * GiB)
        coral.rebuild_upmaps(state, logger)
        assert state["pgs"]["1.0"]["upmaps"] == []

    def test_rebuild_keeps_upmap_whose_removal_would_pass_backfillfull(self, logger):
        # Like test_drops_upmap_that_would_leave_source_under_floor: by PG
        # count (0 -> 2) isn't worth keeping, but sending PG 1.0 back would put
        # OSD 0 (8.5 GiB already used on disk) past 90% of 10 GiB.
        state = make_state({0: (2, 2), 1: (2, 2), 2: (0, 0)},
                           {"1.0": ([2, 1], [(0, 2)]), "1.1": ([0, 1], [])})
        state["backfillfull_ratio"] = 0.9
        for osd in state["osds"].values():
            osd["used"] = GiB
        state["osds"][0]["used"] = int(8.5 * GiB)
        coral.rebuild_upmaps(state, logger)
        assert state["pgs"]["1.0"]["upmaps"] == [(0, 2)]
        assert not coral.is_past_backfillfull(state, 0)

    def test_next_step_moves_fullest_shard_first(self):
        raw = [0, 1, 2]
        items = coral.next_upmap_step(raw, [0, 1, 2], [3, 4, 5], all_in, utilization={1: 0.5, 2: 0.9})
        assert coral.apply_upmap_items(raw, items, all_in) == [0, 1, 5]

    @staticmethod
    def _round(pgs, plan, utilization, nearfull_ratio=0.85):
        cluster = MagicMock()
        cluster.mon_command.return_value = (0, b'', '')
        result = coral.apply_upmap_round(cluster, plan, pgs, all_in, False, MagicMock(),
                                         utilization=utilization, nearfull_ratio=nearfull_ratio)
        sent = [json.loads(c.args[0])["pgid"] for c in cluster.mon_command.call_args_list]
        return result, sent

    def test_only_moves_off_nearfull_osds_start_while_any_remain(self):
        pgs = {"1.0": stepping_pg([0, 1]), "1.1": stepping_pg([5, 6]),
               "1.2": stepping_pg([3, 1], upmaps=[(0, 3), (7, 8)])}    # only drops a dead item
        plan = {"1.0": [2, 1], "1.1": [7, 6], "1.2": [3, 1]}
        (started, remaining), sent = self._round(pgs, plan, {0: 0.9})
        assert (started, remaining) == (2, 3)
        assert set(sent) == {"1.0", "1.2"}

    def test_nearfull_work_still_waiting_holds_others_back(self):
        # 1.0 still has to move off nearfull OSD 0 but is busy backfilling
        # something else, so it can't step this round — and 1.1 still waits.
        pgs = {"1.0": stepping_pg([0, 1], acting=[0, 9], state="active+remapped+backfilling"),
               "1.1": stepping_pg([5, 6])}
        plan = {"1.0": [2, 1], "1.1": [7, 6]}
        (started, remaining), sent = self._round(pgs, plan, {0: 0.9})
        assert (started, remaining) == (0, 2)

    def test_pg_leaving_nearfull_osd_steps_even_when_another_shard_must_go_first(self):
        # 1.0 must leave nearfull OSD 0, but 0's slot goes to OSD 1, which is
        # still in the PG: the first step has to move OSD 1's shard. That step
        # is still the nearfull PG's progress — it must start, not deadlock.
        pgs = {"1.0": stepping_pg([0, 1]), "1.1": stepping_pg([5, 6])}
        plan = {"1.0": [1, 2], "1.1": [7, 6]}
        (started, remaining), sent = self._round(pgs, plan, {0: 0.9})
        assert sent == ["1.0"]

    def test_stuck_nearfull_pg_does_not_hold_everything_back(self):
        # 1.0's move off nearfull OSD 0 is stuck (its target is backfillfull);
        # waiting on it would stall every other PG indefinitely.
        pgs = {"1.0": stepping_pg([0, 1], acting=[0, 9], state="active+remapped+backfill_wait+backfill_toofull"),
               "1.1": stepping_pg([5, 6])}
        plan = {"1.0": [2, 1], "1.1": [7, 6]}
        (started, remaining), sent = self._round(pgs, plan, {0: 0.9})
        assert sent == ["1.1"]

    def test_nearfull_osd_outside_the_plan_holds_nothing_back(self):
        pgs = {"1.0": stepping_pg([0, 1]), "1.1": stepping_pg([5, 6])}
        plan = {"1.0": [2, 1], "1.1": [7, 6]}
        (started, remaining), sent = self._round(pgs, plan, {9: 0.95})
        assert (started, remaining) == (2, 2)

    def test_fullest_source_goes_first(self):
        pgs = {"1.0": stepping_pg([0, 1]), "1.1": stepping_pg([5, 6])}
        plan = {"1.0": [2, 1], "1.1": [7, 6]}
        (started, _), sent = self._round(pgs, plan, {0: 0.88, 5: 0.95})
        assert sent == ["1.1", "1.0"]


class FakeSteppingCluster:
    """Answers osd dump / pg dump and applies pg-upmap-items. A PG whose items
    change backfills for one round, then settles."""

    def __init__(self, raw, upmaps=None, size=3):
        self.raw = raw
        self.upmaps = {pgid: list(upmaps.get(pgid, [])) for pgid in raw} if upmaps else {pgid: [] for pgid in raw}
        self.backfilling = set()
        self.weight = 1
        self.commands = []
        self.flags = ""
        self.balancer = False
        self.fail_queries = 0       # fail this many osd dumps
        self.config = []            # config dump
        self.before = {}            # acting set of a PG while it backfills
        self.pg_dumps = 0
        self.command_rounds = []    # which pg dump each command followed

    def up(self, pgid):
        return coral.apply_upmap_items(self.raw[pgid], self.upmaps[pgid], all_in)

    def mgr_command(self, cmd_json, inbuf, timeout=5):
        assert json.loads(cmd_json)["prefix"] == "balancer status"
        return 0, json.dumps({"active": self.balancer, "mode": "upmap"}).encode(), ""

    def mon_command(self, cmd_json, inbuf, timeout=5):
        cmd = json.loads(cmd_json)
        prefix = cmd["prefix"]
        if prefix == "osd dump":
            if self.fail_queries:
                self.fail_queries -= 1
                return -110, b"", "timed out"
            return 0, json.dumps({
                "crush_version": 1,
                "flags": self.flags,
                "osds": [{"osd": o, "up": 1, "in": 1, "weight": self.weight} for o in range(12)],
                "pools": [{"pool": 1, "pg_num": len(self.raw), "size": 3, "crush_rule": 0}],
                "pg_upmap_items": [{"pgid": pgid, "mappings": [{"from": f, "to": t} for f, t in items]}
                                   for pgid, items in self.upmaps.items() if items],
            }).encode(), ""
        if prefix == "pg dump":
            stats = []
            for pgid in self.raw:
                busy = pgid in self.backfilling
                stats.append({"pgid": pgid, "up": self.up(pgid),
                              "acting": self.before[pgid] if busy else self.up(pgid),
                              "state": "active+remapped+backfilling" if busy else "active+clean",
                              "stat_sum": {"num_bytes": 1}})
            self.backfilling = set()   # everything finishes by the next round
            self.pg_dumps += 1
            return 0, json.dumps({"pg_map": {"pg_stats": stats}}).encode(), ""
        if prefix == "config dump":
            return 0, json.dumps(self.config).encode(), ""
        if prefix in ("osd pg-upmap-items", "osd rm-pg-upmap-items"):
            ids = cmd.get("id", [])
            before = self.up(cmd["pgid"])
            self.upmaps[cmd["pgid"]] = list(zip(ids[::2], ids[1::2]))
            self.commands.append((cmd["pgid"], before, self.up(cmd["pgid"])))
            self.command_rounds.append(self.pg_dumps)
            self.before[cmd["pgid"]] = before
            self.backfilling.add(cmd["pgid"])
            return 0, b"", ""
        raise AssertionError(prefix)


class TestRunUpmapPlan:
    def test_moves_one_shard_per_pg_per_round_until_done(self, logger):
        fake = FakeSteppingCluster({"1.0": [0, 1, 2], "1.1": [3, 4, 5]},
                                   upmaps={"1.1": [(3, 9)]})
        plan = {"1.0": [6, 7, 8], "1.1": [3, 10, 5]}
        fingerprint = coral.plan_fingerprint(json.loads(fake.mon_command('{"prefix": "osd dump"}', b"")[1]))
        sleeps = []
        result = coral.run_upmap_plan(fake, plan, fingerprint, 60, logger, sleep=sleeps.append)

        assert result == "done"
        assert fake.up("1.0") == [6, 7, 8] and fake.up("1.1") == [3, 10, 5]
        # every command moved exactly one shard
        for pgid, before, after in fake.commands:
            assert sum(a != b for a, b in zip(before, after)) == 1, (pgid, before, after)
        # 1.0 needs 3 single-shard steps; 1.1 needs 2 (drop 3 -> 9, then 4 -> 10).
        # A PG backfills for a round after each step, so 1.0 takes rounds 1, 3, 5.
        assert sum(1 for c in fake.commands if c[0] == "1.0") == 3
        assert sum(1 for c in fake.commands if c[0] == "1.1") == 2
        assert sleeps and set(sleeps) == {60}

    def test_cycles_step_one_shard_at_a_time(self, logger):
        fake = FakeSteppingCluster({"1.0": [0, 1, 2]})
        fingerprint = coral.plan_fingerprint(json.loads(fake.mon_command('{"prefix": "osd dump"}', b"")[1]))
        rack = {0: "A", 1: "B", 2: "C", 3: "B", 4: "C", 5: "A", 6: "D"}
        result = coral.run_upmap_plan(fake, {"1.0": [3, 4, 5]}, fingerprint, 60, logger, sleep=lambda s: None,
                                      failure_domains={1: rack}, pool_osds={1: list(rack)})
        assert result == "done" and fake.up("1.0") == [3, 4, 5]
        assert [sum(a != b for a, b in zip(before, after)) for _, before, after in fake.commands] == [1, 1, 1, 1]

    def run(self, fake, plan, logger, sleep=lambda s: None):
        fingerprint = coral.plan_fingerprint(json.loads(fake.mon_command('{"prefix": "osd dump"}', b"")[1]))
        return coral.run_upmap_plan(fake, plan, fingerprint, 60, logger, sleep=sleep)

    def test_waits_while_backfill_is_blocked(self, logger):
        fake = FakeSteppingCluster({"1.0": [0, 1, 2]})
        fake.flags = "norebalance"
        def sleep(_):
            if len(sleeps) == 1:
                fake.flags = ""     # the operator unsets it
            sleeps.append(_)
        sleeps = []
        assert self.run(fake, {"1.0": [6, 1, 2]}, logger, sleep) == "done"
        assert len(fake.commands) == 1 and len(sleeps) >= 2

    def test_stops_if_the_balancer_is_turned_on(self, logger):
        fake = FakeSteppingCluster({"1.0": [0, 1, 2]})
        fake.balancer = True
        with pytest.raises(coral.PreflightError):
            self.run(fake, {"1.0": [6, 1, 2]}, logger)
        assert fake.commands == []

    def test_retries_failed_queries(self, logger):
        fake = FakeSteppingCluster({"1.0": [0, 1, 2]})
        fingerprint = coral.plan_fingerprint(json.loads(fake.mon_command('{"prefix": "osd dump"}', b"")[1]))
        fake.fail_queries = coral.MAX_FAILED_ROUNDS - 1
        assert coral.run_upmap_plan(fake, {"1.0": [6, 1, 2]}, fingerprint, 60, logger,
                                    sleep=lambda s: None) == "done"
        fake.fail_queries = coral.MAX_FAILED_ROUNDS
        with pytest.raises(coral.CephCommandError):
            coral.run_upmap_plan(fake, {"1.0": [0, 1, 2]}, fingerprint, 60, logger, sleep=lambda s: None)

    def test_starts_only_what_can_backfill_right_away(self, logger):
        # Both PGs move a shard to OSD 6, which takes one backfill at a time:
        # 1.1 waits for 1.0's backfill to finish instead of queueing behind it.
        fake = FakeSteppingCluster({"1.0": [0, 1, 2], "1.1": [3, 4, 5]})
        fake.config = [{"section": "osd", "name": "osd_op_queue", "value": "wpq", "mask": ""},
                       {"section": "osd", "name": "osd_max_backfills", "value": "1", "mask": ""}]
        fingerprint = coral.plan_fingerprint(json.loads(fake.mon_command('{"prefix": "osd dump"}', b"")[1]))
        osds = {o: {"device_class": "hdd", "crush_location": {}} for o in range(12)}
        assert coral.run_upmap_plan(fake, {"1.0": [6, 1, 2], "1.1": [3, 6, 5]}, fingerprint, 60, logger,
                                    sleep=lambda s: None, osds=osds) == "done"
        assert [c[0] for c in fake.commands] == ["1.0", "1.1"]
        assert fake.command_rounds == [1, 3]    # round 2: 1.0 still backfilling onto 6
        # --max-backfills 2 lets both go at once
        fake = FakeSteppingCluster({"1.0": [0, 1, 2], "1.1": [3, 4, 5]})
        coral.run_upmap_plan(fake, {"1.0": [6, 1, 2], "1.1": [3, 6, 5]}, fingerprint, 60, logger,
                             sleep=lambda s: None, osds=osds, max_backfills=2)
        assert fake.command_rounds == [1, 1]

    def test_replans_when_the_cluster_changes(self, logger):
        fake = FakeSteppingCluster({"1.0": [0, 1, 2]})
        fingerprint = coral.plan_fingerprint(json.loads(fake.mon_command('{"prefix": "osd dump"}', b"")[1]))
        fake.weight = 0.5   # someone reweighted an OSD
        assert coral.run_upmap_plan(fake, {"1.0": [6, 7, 8]}, fingerprint, 60, logger, sleep=lambda s: None) == "replan"
        assert fake.commands == []


def config_entry(section, name, value, mask=""):
    return {"section": section, "name": name, "value": str(value), "mask": mask}


class TestFillGate:
    """apply_upmap_round() with osd_sizes: no step takes an OSD past the fill
    limit, counting what's already on its way to it."""
    SIZES = {o: 10 * GiB for o in range(10)}
    # A 1 GiB shard already backfilling off osd.2 (to osd.3): osd.2 ends a
    # shard emptier, and the round isn't idle
    LEAVING = {"1.8": stepping_pg([3, 6], acting=[2, 6], state="active+remapped+backfilling")}

    def round(self, pgs, plan, util, fill_limit=0.9, extra=None, limits=None):
        extra = self.LEAVING if extra is None else extra
        cluster = MagicMock()
        cluster.mon_command.return_value = (0, b'', '')
        started, remaining = coral.apply_upmap_round(
            cluster, {**{g: pg['up'] for g, pg in extra.items()}, **plan}, {**extra, **pgs}, all_in, False,
            MagicMock(), utilization=util, nearfull_ratio=0.85, max_backfills=limits or {}, osd_sizes=self.SIZES,
            shard_divisor={1: 1}, fill_limit=fill_limit)
        sent = [json.loads(c.args[0])["pgid"] for c in cluster.mon_command.call_args_list]
        return started, sent

    def test_holds_a_step_that_would_overfill(self):
        pgs = {"1.0": stepping_pg([0, 1])}
        # osd.2 at 85% of 10 GiB: one more 1 GiB shard makes 95%
        assert self.round(pgs, {"1.0": [0, 2]}, {2: 0.85}) == (0, [])
        assert self.round(pgs, {"1.0": [0, 2]}, {2: 0.85}, fill_limit=0.96) == (1, ["1.0"])

    def test_counts_shards_on_their_way(self):
        pgs = {"1.0": stepping_pg([0, 1]),
               "1.1": stepping_pg([3, 2], acting=[3, 4], state="active+remapped+backfilling")}
        plan = {"1.0": [0, 2], "1.1": [3, 2]}
        # 75% + 1 GiB arriving + 1 GiB more = 95% (osd.2 has two backfill slots)
        assert self.round(pgs, plan, {2: 0.75}, limits={2: 2}) == (0, [])
        assert self.round(pgs, plan, {2: 0.65}, limits={2: 2}) == (1, ["1.0"])

    def test_osd_may_reach_its_own_final_fill(self):
        # Nothing leaves osd.2: it ends at 95% once balanced, so 90% doesn't stop it
        elsewhere = {"1.9": stepping_pg([8, 9], acting=[8, 7], state="active+remapped+backfilling")}
        pgs = {"1.0": stepping_pg([0, 1])}
        assert self.round(pgs, {"1.0": [0, 2]}, {2: 0.85}, extra=elsewhere) == (1, ["1.0"])
        gate = coral.FillGate({"1.0": [0, 2]}, pgs, {2: 0.85}, self.SIZES, {1: 1}, 0.9)
        assert gate.room[2] == pytest.approx(1 * GiB)

    def test_moves_off_a_squeezed_osd_go_first(self):
        pgs = {
            "1.0": stepping_pg([0, 1]),     # wants osd.2, which has no room until 1.2 leaves it
            "1.3": stepping_pg([5, 6]),     # competes with 1.2 for osd.4's one backfill slot
            "1.2": stepping_pg([3, 2]),     # moves a shard off osd.2 (its primary, osd.3, is free)
        }
        plan = {"1.0": [0, 2], "1.3": [5, 4], "1.2": [3, 4]}
        started, sent = self.round(pgs, plan, {2: 0.85})
        assert sent == ["1.2"]

    def test_starts_the_least_overshoot_when_nothing_moves(self, logger):
        # osd.2 and osd.5 each wait for the other's shard to leave first
        cluster = MagicMock()
        cluster.mon_command.return_value = (0, b'', '')
        pgs = {"1.0": stepping_pg([2, 7]), "1.1": stepping_pg([5, 6])}
        plan = {"1.0": [5, 7], "1.1": [2, 6]}
        started, _ = coral.apply_upmap_round(
            cluster, plan, pgs, all_in, False, logger, utilization={2: 0.88, 5: 0.86}, nearfull_ratio=0.85,
            max_backfills={}, osd_sizes=self.SIZES, shard_divisor={1: 1}, fill_limit=0.9)
        assert started == 1
        assert json.loads(cluster.mon_command.call_args.args[0])["pgid"] == "1.0"     # osd.5 has more room
        logger.warning.assert_called_once()

    def test_ec_shards_are_num_bytes_over_k(self):
        pg = {**stepping_pg([0, 1, 2]), "num_bytes": 4 * GiB}
        gate = coral.FillGate({"2.0": [0, 1, 3]}, {"2.0": pg}, {}, self.SIZES, {2: 4}, 0.9)
        assert gate.shard("2.0") == GiB

    def test_shard_divisors_from_osd_dump(self):
        osd_dump = {"pools": [{"pool": 1, "type": 1}, {"pool": 2, "type": 3, "erasure_code_profile": "p"},
                              {"pool": 3, "type": 3, "erasure_code_profile": "missing"}],
                    "erasure_code_profiles": {"p": {"k": "8", "m": "3"}}}
        assert coral.shard_divisors(osd_dump) == {1: 1, 2: 8, 3: 1}

    @pytest.mark.parametrize("text, value", [("0.9", 0.9), ("90", 0.9), ("90%", 0.9), ("0.85", 0.85), ("1", 1.0)])
    def test_max_fill_option(self, text, value):
        assert coral.fill_ratio(text) == pytest.approx(value)

    @pytest.mark.parametrize("text", ["0", "-5", "150", "lots"])
    def test_max_fill_option_rejects(self, text):
        with pytest.raises(argparse.ArgumentTypeError):
            coral.fill_ratio(text)


class TestFullestFirst:
    """apply_upmap_round() gives the free backfill slots to steps moving data
    off the fullest OSDs, counting what's already moving onto and off them."""
    SIZES = {o: 10 * GiB for o in range(10)}

    def round(self, pgs, plan, util, sizes=SIZES, limits=None):
        cluster = MagicMock()
        cluster.mon_command.return_value = (0, b'', '')
        coral.apply_upmap_round(
            cluster, {**{g: pg['up'] for g, pg in pgs.items()}, **plan}, pgs, all_in, False, MagicMock(),
            utilization=util, nearfull_ratio=0.85, max_backfills=limits or {}, osd_sizes=sizes,
            shard_divisor={1: 1} if sizes else None)
        return [json.loads(c.args[0]) for c in cluster.mon_command.call_args_list]

    def test_fullest_source_gets_the_slot(self):
        # both want osd.9's one backfill slot; osd.4 is fuller than osd.1
        pgs = {"1.0": stepping_pg([0, 1]), "1.1": stepping_pg([3, 4])}
        plan = {"1.0": [0, 9], "1.1": [3, 9]}
        for sizes in (self.SIZES, None):
            assert [c["pgid"] for c in self.round(pgs, plan, {1: 0.5, 4: 0.7}, sizes)] == ["1.1"]

    def test_reranks_as_steps_are_taken(self):
        # osd.1 (80%) has two shards to give, osd.4 (75%) one; osd.9 takes two.
        # Once one 1 GiB shard is leaving osd.1 it's at 70%, so osd.4 goes next
        pgs = {"1.0": stepping_pg([0, 1]), "1.2": stepping_pg([2, 1]), "1.1": stepping_pg([3, 4])}
        plan = {"1.0": [0, 9], "1.2": [2, 9], "1.1": [3, 9]}
        sent = self.round(pgs, plan, {1: 0.8, 4: 0.75}, limits={9: 2})
        assert [c["pgid"] for c in sent] == ["1.0", "1.1"]
        # without sizes there's nothing to re-rank by: both off osd.1
        sent = self.round(pgs, plan, {1: 0.8, 4: 0.75}, sizes=None, limits={9: 2})
        assert [c["pgid"] for c in sent] == ["1.0", "1.2"]

    def test_counts_shards_already_leaving(self):
        # a 1 GiB shard already backfilling off osd.1 leaves it at 70%, below osd.4
        pgs = {"1.0": stepping_pg([0, 1]), "1.1": stepping_pg([3, 4]),
               "1.8": stepping_pg([5, 6], acting=[1, 6], state="active+remapped+backfilling")}
        plan = {"1.0": [0, 9], "1.1": [3, 9]}
        assert [c["pgid"] for c in self.round(pgs, plan, {1: 0.8, 4: 0.75})] == ["1.1"]

    def test_pg_moves_its_fullest_shard_first(self):
        # osd.1 reads 80%, but with a shard already leaving it's at 70%, below osd.4
        pgs = {"1.0": stepping_pg([1, 4]),
               "1.8": stepping_pg([5, 6], acting=[1, 6], state="active+remapped+backfilling")}
        sent = self.round(pgs, {"1.0": [8, 9]}, {1: 0.8, 4: 0.75}, limits={1: 2})
        assert [(c["pgid"], c["id"]) for c in sent] == [("1.0", [4, 9])]

    def test_fill_counts_backfills_both_ways(self):
        pgs = {"1.0": stepping_pg([2, 3], acting=[1, 3], state="active+remapped+backfilling")}
        gate = coral.FillGate({}, pgs, {1: 0.5, 2: 0.5}, self.SIZES, {1: 1}, None)
        assert gate.fill(1) == pytest.approx(0.4) and gate.fill(2) == pytest.approx(0.6)
        assert gate.fill(42) is None
        assert gate.short("1.0", pgs["1.0"], [2, 3]) == []     # no ratio: nothing held back
        gate.arrive("1.0", [7], [3])
        assert gate.fill(7) == pytest.approx(0.1) and gate.fill(3) == pytest.approx(-0.1)


class TestBalanceFirst:
    """plan_upmaps() plans the balance from where the data is now, and the
    cleanup of old upmaps from CRUSH's placement; apply_upmap_round() steps
    each PG to its balance target first and keeps cleanup off OSDs that still
    have balancing to do."""

    @staticmethod
    def pinned_state(extra=None):
        # (0 -> 2) on 1.0 and (2 -> 4) on 1.1 shuffle data through osd.2
        targets = {0: (0, 0), 1: (1, 1), 2: (1, 2), 3: (1, 1), 4: (1, 1)}
        pgs = {"1.0": ([2, 1], [(0, 2)]), "1.1": ([4, 3], [(2, 4)])}
        if extra:
            targets[5] = (1, 1)
            pgs["1.2"] = ([3, 1], [])       # puts osd.1 and osd.3 over their ceil
        state = make_state(targets, pgs)
        state["fingerprint"] = None
        return state

    def test_in_range_cluster_has_only_cleanup(self, logger):
        plan, _ = coral.plan_upmaps(self.pinned_state(), logger)
        assert plan.balance == {}
        assert {g: sorted(t) for g, t in plan.items()} == {"1.0": [1, 4], "1.1": [2, 3]}

    def test_balance_plan_keeps_old_upmaps_in_place(self, logger):
        plan, _ = coral.plan_upmaps(self.pinned_state(extra=True), logger)
        # Two moves bring osd.1 and osd.3 into range; the old pins stay put
        assert plan.balance == {"1.0": [2, 5], "1.1": [4, 2]}
        # The full plan drops the pins and ends where today's plan does
        assert {g: sorted(t) for g, t in plan.items()} == {"1.0": [4, 5], "1.1": [2, 3], "1.2": [1, 2]}

    def test_pg_only_the_balance_plan_moves_goes_back(self, logger, monkeypatch):
        # Pretend the full plan finds nothing to change: the PGs balancing
        # moves are still in the plan, targeting where they are now
        balance_pass = coral.balance_off_target_osds
        calls = []

        def balance_once(state, log):
            calls.append(1)
            if len(calls) == 1:
                balance_pass(state, log)
        monkeypatch.setattr(coral, "balance_off_target_osds", balance_once)
        monkeypatch.setattr(coral, "rebuild_upmaps", lambda state, log: coral.start_from_current(state))
        plan, _ = coral.plan_upmaps(self.pinned_state(extra=True), logger)
        assert plan.balance == {"1.0": [2, 5], "1.1": [4, 2]}
        assert dict(plan) == {"1.0": [2, 1], "1.1": [4, 3]}

    @staticmethod
    def round(plan, pgs, util=None, limits=None, sizes=True):
        cluster = MagicMock()
        cluster.mon_command.return_value = (0, b'', '')
        coral.apply_upmap_round(cluster, plan, pgs, all_in, False, MagicMock(), utilization=util or {},
                                nearfull_ratio=0.85, max_backfills=limits if limits is not None else {},
                                osd_sizes={o: 10 * GiB for o in range(10)} if sizes else None,
                                shard_divisor={1: 1} if sizes else None)
        return [(c["pgid"], c.get("id")) for c in map(lambda c: json.loads(c.args[0]),
                                                      cluster.mon_command.call_args_list)]

    def test_steps_to_balance_target_first(self):
        # Balancing moves slot 0 (0 -> 5); cleanup then moves slot 1 (1 -> 6)
        pgs = {"1.0": stepping_pg([0, 1])}
        plan = coral.UpmapPlan({"1.0": [5, 6]}, {"1.0": [5, 1]})
        assert self.round(plan, pgs) == [("1.0", [0, 5])]

    def test_moves_on_to_plan_target_and_not_back(self):
        # At its balance target: on to the plan target, which is where it was
        pgs = {"1.0": stepping_pg([5, 1], upmaps=[(0, 5)])}
        plan = coral.UpmapPlan({"1.0": [0, 1]}, {"1.0": [5, 1]})
        assert self.round(plan, pgs) == [("1.0", None)]     # rm-pg-upmap-items
        assert plan.balanced == {"1.0"}
        pgs["1.0"] = stepping_pg([0, 1])
        assert self.round(plan, pgs) == []

    def test_pg_at_plan_target_still_heads_for_balance_target(self):
        # The full plan leaves 1.0 where it is; balancing still moves it first
        pgs = {"1.0": stepping_pg([0, 1])}
        plan = coral.UpmapPlan({"1.0": [0, 1]}, {"1.0": [5, 1]})
        assert self.round(plan, pgs) == [("1.0", [0, 5])]

    def test_cleanup_waits_for_balancing_on_its_osds(self):
        pgs = {"1.0": stepping_pg([0, 1]),      # balancing: 1 -> 9
               "1.1": stepping_pg([2, 3]),      # cleanup onto osd.9: waits
               "1.2": stepping_pg([1, 4]),      # cleanup with osd.1 (balancing's source) as primary: waits
               "1.3": stepping_pg([6, 7])}      # cleanup elsewhere: goes
        plan = coral.UpmapPlan({"1.0": [0, 9], "1.1": [2, 9], "1.2": [1, 8], "1.3": [6, 5]},
                               {"1.0": [0, 9]})
        assert sorted(self.round(plan, pgs)) == [("1.0", [1, 9]), ("1.3", [7, 5])]
        # once balancing has landed, cleanup on those OSDs goes too
        pgs["1.0"] = stepping_pg([0, 9], upmaps=[(1, 9)])
        assert sorted(g for g, _ in self.round(plan, pgs, limits={9: 2})) == ["1.1", "1.2", "1.3"]

    def test_backfilling_balance_keeps_its_osds_busy(self):
        pgs = {"1.0": stepping_pg([0, 9], acting=[0, 1], state="active+remapped+backfilling",
                                  upmaps=[(1, 9)]),
               "1.1": stepping_pg([2, 3])}      # cleanup onto osd.9: waits
        plan = coral.UpmapPlan({"1.0": [0, 9], "1.1": [2, 9]}, {"1.0": [0, 9]})
        assert self.round(plan, pgs, limits={9: 2}) == []

    def test_furthest_from_goal_first(self):
        # Both need osd.0's one local slot (it's their primary). osd.1 is
        # fuller (70%), but osd.4 (60%) also gives 1.2's shard (peering, so
        # not this round) and ends 20 points lower; osd.1 only 10 points
        pgs = {"1.0": stepping_pg([0, 1]), "1.1": stepping_pg([0, 4]),
               "1.2": stepping_pg([5, 4], state="peering")}
        plan = {"1.0": [0, 9], "1.1": [0, 8], "1.2": [5, 7]}
        util = {1: 0.7, 4: 0.6, 8: 0.55, 9: 0.55}
        assert [g for g, _ in self.round(plan, pgs, util=util)] == ["1.1"]
        # without sizes there's no goal: fullest first
        assert [g for g, _ in self.round(plan, pgs, util=util, sizes=False)] == ["1.0"]

    def test_target_far_below_its_goal_counts(self):
        # osd.8 is empty and takes two shards; osd.9 is at 50% and takes one:
        # the move onto osd.8 goes first for osd.1's one slot
        pgs = {"1.0": stepping_pg([1, 2]), "1.1": stepping_pg([1, 3]), "1.2": stepping_pg([5, 6])}
        plan = {"1.0": [1, 9], "1.1": [1, 8], "1.2": [5, 8]}
        sent = self.round(plan, pgs, util={2: 0.6, 3: 0.6, 6: 0.6, 9: 0.5}, limits={1: 1})
        assert ("1.1", [3, 8]) in sent and "1.0" not in [g for g, _ in sent]

    def test_dry_run_splits_balance_and_cleanup(self, logger, capsys):
        state = make_state({0: (0, 0), 1: (1, 1), 2: (0, 1), 3: (1, 1)}, {"1.0": ([0, 1], [])})
        state["pgs"]["1.0"]["state"] = ["active", "clean"]
        coral.print_upmap_plan(state, coral.UpmapPlan({"1.0": [3, 2]}, {"1.0": [3, 1]}), 60, logger)
        out = capsys.readouterr().out
        assert "2 shard move(s) in total: 1 to balance, 1 to clean up old upmaps" in out
        assert "Balancing goes first." in out


class TestStepsSkippedForBusyPrimaries:
    """apply_upmap_round() doesn't work out steps for settled PGs whose primary
    has no free backfill slot: they couldn't start anyway."""

    @staticmethod
    def counting_steps(monkeypatch):
        calls = []
        real = coral.next_upmap_step

        def counted(raw, current_up, *args, **kwargs):
            calls.append(list(current_up))
            return real(raw, current_up, *args, **kwargs)
        monkeypatch.setattr(coral, "next_upmap_step", counted)
        return calls

    def test_pg_whose_primary_is_busy_isnt_worked_out(self, logger, monkeypatch):
        calls = self.counting_steps(monkeypatch)
        cluster = MagicMock()
        cluster.mon_command.return_value = (0, b'', '')
        pgs = {
            # osd.0 is busy as the primary of a backfill
            "1.0": stepping_pg([0, 7], acting=[0, 6], state="active+remapped+backfilling"),
            "1.1": stepping_pg([0, 1]),
            "1.2": stepping_pg([3, 4]),
        }
        plan = {"1.0": [0, 7], "1.1": [0, 5], "1.2": [3, 8]}
        started, remaining = coral.apply_upmap_round(cluster, plan, pgs, all_in, False, logger,
                                                     max_backfills={})
        assert (started, remaining) == (1, 2)    # 1.0 is at its target already
        assert calls == [[3, 4]]
        assert json.loads(cluster.mon_command.call_args.args[0])["pgid"] == "1.2"

    def test_busy_urgent_pg_still_holds_back_the_rest(self, logger, monkeypatch):
        calls = self.counting_steps(monkeypatch)
        cluster = MagicMock()
        cluster.mon_command.return_value = (0, b'', '')
        pgs = {
            "1.0": stepping_pg([0, 7], acting=[0, 6], state="active+remapped+backfilling"),
            "1.1": stepping_pg([0, 1]),         # moves off nearfull osd.1, but osd.0 is busy
            "1.2": stepping_pg([3, 4]),
        }
        plan = {"1.0": [0, 7], "1.1": [0, 5], "1.2": [3, 8]}
        started, remaining = coral.apply_upmap_round(cluster, plan, pgs, all_in, False, logger,
                                                     utilization={1: 0.9}, nearfull_ratio=0.85,
                                                     max_backfills={})
        assert (started, remaining) == (0, 2)
        assert calls == [[3, 4]]
        cluster.mon_command.assert_not_called()


class TestBackfillSlots:
    OSD = {"device_class": "hdd", "crush_location": {"host": "host0", "rack": "r1", "root": "default"}}

    def test_crush_locations_skip_shadow_buckets(self):
        tree = {"nodes": [
            {"id": -1, "name": "default", "type": "root", "children": [-2]},
            {"id": -2, "name": "host0", "type": "host", "children": [0]},
            {"id": -3, "name": "default~hdd", "type": "root", "children": [-4]},
            {"id": -4, "name": "host0~hdd", "type": "host", "children": [0]},
            {"id": 0, "name": "osd.0", "type": "osd", "children": []},
        ]}
        assert coral.crush_locations(tree) == {0: {"host": "host0", "root": "default"}}

    def test_config_precedence(self):
        value = lambda config, osd_id=0: coral.osd_config_value(config, osd_id, self.OSD, "osd_max_backfills")
        name = "osd_max_backfills"
        assert value([]) is None
        assert value([config_entry("global", name, 5)]) == "5"
        assert value([config_entry("osd", name, 2), config_entry("global", name, 5)]) == "2"
        assert value([config_entry("osd.0", name, 4), config_entry("osd", name, 2)]) == "4"
        assert value([config_entry("osd.1", name, 4), config_entry("osd", name, 2)]) == "2"
        assert value([config_entry("osd.*", name, 20)]) is None     # not a real section
        # a matching mask beats no mask in the same section; others don't apply
        assert value([config_entry("osd", name, 2), config_entry("osd", name, 3, "class:hdd")]) == "3"
        assert value([config_entry("osd", name, 2), config_entry("osd", name, 3, "class:ssd")]) == "2"
        assert value([config_entry("osd", name, 1, "root:archive"), config_entry("osd", name, 2)]) == "2"
        assert value([config_entry("osd", name, 2), config_entry("osd", name, 6, "rack:r1/class:hdd"),
                      config_entry("osd", name, 3, "host:host0")]) == "6"

    def test_limits(self):
        osds = {0: self.OSD}
        wpq = config_entry("osd", "osd_op_queue", "wpq")
        three = config_entry("osd", "osd_max_backfills", 3)
        override = config_entry("osd", "osd_mclock_override_recovery_settings", "true")
        assert coral.backfill_limits([], osds, "reef") == {0: 1}
        assert coral.backfill_limits([wpq, three], osds, "reef") == {0: 3}
        # mclock (quincy's default) holds it at 1 unless overridden
        assert coral.backfill_limits([three], osds, "reef") == {0: 1}
        assert coral.backfill_limits([three, override], osds, "reef") == {0: 3}
        # before quincy the default queue is wpq
        assert coral.backfill_limits([three], osds, "pacific") == {0: 3}

    def test_reservations(self):
        pgs = {
            "1.0": stepping_pg([0, 1, 6], acting=[0, 1, 2], state="active+remapped+backfilling"),
            "1.1": stepping_pg([3, 4, 6], acting=[3, 4, 5], state="active+remapped+backfill_wait"),
            "1.2": stepping_pg([7, 8, 9], acting=[7, 8, 5], state="active+remapped+backfill_wait+backfill_toofull"),
            "1.3": stepping_pg([0, 4, 7], state="active+recovering+degraded"),
            "1.4": stepping_pg([1, 8, 9], acting=[1, 8, 2], state="peering"),
            "1.5": stepping_pg([2, 3, 5]),
        }
        pgs["1.1"]["acting_primary"] = 4
        local, remote = coral.backfill_reservations(pgs)
        assert local == {0: 2, 4: 1, 1: 1}
        assert remote == {6: 2, 4: 1, 7: 1, 9: 1}

    def test_ec_reservations_are_per_shard(self):
        # Shards 0 and 1 swap OSDs (as upmap-remapped can leave them): every
        # OSD is in both sets, but osd.1 and osd.2 each take a remote slot,
        # the primary's own OSD too (for its other shard)
        pgs = {"2.0": stepping_pg([2, 1, 3], acting=[1, 2, 3], state="active+remapped+backfilling"),
               "1.0": stepping_pg([5, 4, 6], acting=[4, 5, 6], state="active+remapped+backfilling")}
        local, remote = coral.backfill_reservations(pgs, erasure_pools={2})
        assert local == {1: 1, 4: 1}
        assert remote == {1: 1, 2: 1}       # the replicated 1.0 backfills nothing
        assert coral.backfill_reservations(pgs)[1] == {}

    def test_step_waits_for_a_slot_held_by_swapped_shards(self):
        pgs = {"2.0": stepping_pg([2, 1, 3], acting=[1, 2, 3], state="active+remapped+backfilling"),
               "2.1": stepping_pg([7, 8, 9])}
        limits = {o: 1 for o in range(10)}
        (started, _), _ = self.round(pgs, {"2.1": [2, 8, 9]}, limits, erasure_pools={2})
        assert started == 0
        (started, _), _ = self.round(pgs, {"2.1": [4, 8, 9]}, limits, erasure_pools={2})
        assert started == 1

    def test_round_kwargs_name_the_ec_pools(self):
        osd_dump = {"osds": [], "pools": [{"pool": 1, "type": 1, "size": 3},
                                          {"pool": 2, "type": 3, "size": 6, "erasure_code_profile": "p"}],
                    "erasure_code_profiles": {"p": {"k": "4", "m": "2"}}}
        assert coral.round_kwargs(osd_dump, {"pg_map": {}}, {}, {}, None)["erasure_pools"] == {2}

    def round(self, pgs, plan, max_backfills, **kwargs):
        cluster = MagicMock()
        cluster.mon_command.return_value = (0, b'', '')
        result = coral.apply_upmap_round(cluster, plan, pgs, all_in, False, MagicMock(),
                                         max_backfills=max_backfills, **kwargs)
        sent = [json.loads(c.args[0]) for c in cluster.mon_command.call_args_list]
        return result, sent

    def test_round_starts_only_steps_with_free_slots(self):
        pgs = {"1.0": stepping_pg([0, 1]), "1.1": stepping_pg([2, 3]),
               "1.2": stepping_pg([4, 5]),
               "1.3": stepping_pg([3, 7], acting=[3, 8], state="active+remapped+backfilling"),
               "1.4": stepping_pg([4, 1], upmaps=[(9, 4), (6, 7)])}     # only drops a dead item
        plan = {"1.0": [9, 1], "1.1": [2, 9], "1.2": [4, 6], "1.4": [4, 1]}
        limits = {o: 1 for o in range(10)}
        (started, remaining), sent = self.round(pgs, plan, limits)
        # 1.1 needs OSD 9, which 1.0 just took; 1.2's primary is free and so
        # is OSD 6; 1.4 moves no data
        assert [c["pgid"] for c in sent] == ["1.0", "1.2", "1.4"]
        assert (started, remaining) == (3, 4)
        # a primary already busy with a backfill holds its PG back
        (started, _), sent = self.round({"1.1": pgs["1.1"], "1.5": stepping_pg([7, 2], acting=[7, 8],
                                         state="active+remapped+backfilling")}, {"1.1": [2, 9]}, limits)
        assert started == 1
        (started, _), sent = self.round({"1.1": pgs["1.1"], "1.5": stepping_pg([2, 9], acting=[2, 8],
                                         state="active+remapped+backfilling")}, {"1.1": [2, 9]}, limits)
        assert started == 0

    def test_step_prefers_a_target_with_a_free_slot(self):
        # OSD 6 is busy; the PG moves its other shard (to 7) first
        pgs = {"1.0": stepping_pg([0, 1, 2]),
               "1.1": stepping_pg([3, 6], acting=[3, 8], state="active+remapped+backfilling")}
        (started, _), sent = self.round(pgs, {"1.0": [6, 7, 2]}, {o: 1 for o in range(10)},
                                        utilization={0: 0.9})
        assert started == 1 and sent[0]["id"] == [1, 7]


NONE = coral.CRUSH_ITEM_NONE


def recovery_state(pgs, pool_type="erasure", hosts=None):
    """OSDs 0-7 (10 GiB; 2 GiB used, 1 GiB on 6 and 7; one host each unless
    hosts says otherwise), OSD 0 failed (down, out); pool 1 is EC 2+1 or 3x
    replicated."""
    hosts = hosts or {}
    state = {
        "osds": {o: {"up": 1, "in": 1, "size": 10 * GiB, "used": (1 if o in (6, 7) else 2) * GiB,
                     "crush_weight": 1.0} for o in range(8)},
        "pgs": {pgid: {"up": list(up), "acting": list(acting), "state": state.split("+"),
                       "upmaps": list(upmaps), "num_bytes": GiB}
                for pgid, (up, acting, state, upmaps) in pgs.items()},
        "pools": {1: {"name": "p", "type": pool_type, "crush_rule": 0, "size": 3, "k": 2, "pgs": len(pgs)}},
        "crush_rules": {0: {"name": "r", "valid_osds": list(range(8)),
                            "steps": [{"op": "take", "item_name": "default"},
                                      {"op": "chooseleaf_indep", "num": 0, "type": "host"},
                                      {"op": "emit"}]}},
        "osd_bucket_maps": {"host": {o: hosts.get(o, f"host{o}") for o in range(8)}},
        "backfillfull_ratio": 0.9, "nearfull_ratio": 0.85, "full_ratio": 0.95,
        "upmap_queue": {},
    }
    state["osds"][0].update(up=0, **{"in": 0})
    return state


DEGRADED = "active+undersized+degraded+remapped+backfill_wait"


class TestRecovery:
    def test_detects_degraded_and_undersized(self):
        pgs = {"1.0": stepping_pg([0, 1], state="active+undersized+degraded"),
               "1.1": stepping_pg([0, 1], state="active+undersized"),
               "1.2": stepping_pg([0, 1], state="active+recovering+degraded"),
               "1.3": stepping_pg([0, 1], acting=[0, 2], state="active+remapped+backfilling")}
        assert coral.degraded_pgs(pgs) == {"1.0", "1.1", "1.2"}

    def test_spreads_rebuilds_over_osds(self):
        # Ceph sent both rebuilds of OSD 0's shards to OSD 5
        state = recovery_state({"1.0": ([5, 1, 2], [NONE, 1, 2], DEGRADED, []),
                                "1.1": ([5, 3, 4], [NONE, 3, 4], DEGRADED, [])})
        pins, report = coral.recovery_pins(state)
        targets = report["targets"]
        assert pins == {"1.1": [(5, 6)]}
        assert targets == {5: 1, 6: 1}

    def test_respects_failure_domains(self):
        state = recovery_state({"1.0": ([5, 1, 2], [NONE, 1, 2], DEGRADED, []),
                                "1.1": ([5, 3, 4], [NONE, 3, 4], DEGRADED, [])}, hosts={6: "host3"})
        assert coral.recovery_pins(state)[0] == {"1.1": [(5, 7)]}

    def test_never_past_backfillfull_and_avoids_nearfull(self):
        state = recovery_state({"1.0": ([5, 1, 2], [NONE, 1, 2], DEGRADED, []),
                                "1.1": ([5, 3, 4], [NONE, 3, 4], DEGRADED, [])})
        state["osds"][6]["used"] = int(8.8 * GiB)    # + 0.5 GiB shard: past 90%
        for osd_id in (1, 2, 3, 4):
            state["osds"][osd_id]["used"] = int(8.2 * GiB)  # + 0.5 GiB: past 85%
        state["osds"][7]["used"] = int(8.1 * GiB)
        pins, report = coral.recovery_pins(state)
        targets = report["targets"]
        assert pins == {} and targets == {5: 2}      # sharing OSD 5 beats filling one past nearfull
        # with nowhere else to go, nearfull is better than not rebuilding;
        # never past backfillfull (OSD 6)
        state["osds"][5]["used"] = int(8.8 * GiB)
        pins, report = coral.recovery_pins(state)
        targets = report["targets"]
        assert pins == {"1.0": [(5, 7)], "1.1": [(5, 1)]} and 6 not in targets

    def test_started_rebuild_keeps_its_target(self):
        state = recovery_state({"1.0": ([5, 1, 2], [NONE, 1, 2], DEGRADED, []),
                                "1.1": ([5, 3, 4], [NONE, 3, 4], "active+undersized+degraded+remapped+backfilling", [])})
        assert coral.recovery_pins(state)[0] == {"1.0": [(5, 6)]}

    def test_targets_stay_put_between_rounds(self):
        state = recovery_state({"1.0": ([5, 1, 2], [NONE, 1, 2], DEGRADED, []),
                                "1.1": ([5, 3, 4], [NONE, 3, 4], DEGRADED, [])})
        chosen = {}
        pins, _ = coral.recovery_pins(state, chosen)
        coral.apply_pins(state, pins)
        assert coral.recovery_pins(state, chosen)[0] == {}

    def test_pins_everything_else_where_it_is(self):
        state = recovery_state({
            # OSD 0 is down but not out: Ceph has no target for its shard yet;
            # the misplaced shard (4 -> 7) goes back to 4
            "1.0": ([NONE, 3, 7], [NONE, 3, 4], "active+undersized+degraded+remapped+backfilling", []),
            # not degraded: pinned to its acting set
            "1.1": ([5, 6, 7], [1, 2, 3], "active+remapped+backfill_wait", []),
        })
        state["osds"][0]["in"] = 1
        pins, report = coral.recovery_pins(state)
        targets = report["targets"]
        assert pins == {"1.0": [(7, 4)], "1.1": [(5, 1), (6, 2), (7, 3)]}
        assert targets == {}

    def test_replicated(self):
        state = recovery_state({"1.0": ([1, 2, 5], [1, 2], DEGRADED, []),
                                "1.1": ([3, 4, 5], [3, 4], DEGRADED, [])}, pool_type="replica")
        pins, report = coral.recovery_pins(state)
        targets = report["targets"]
        assert pins == {"1.1": [(5, 6)]} and targets == {5: 1, 6: 1}

    # three hosts for an EC 2+1 pool: every PG uses every host
    THREE_HOSTS = {0: "host0", 3: "host0", 6: "host0", 1: "host1", 4: "host1", 7: "host1", 2: "host2", 5: "host2"}

    def test_needs_another_failure_domain(self, capsys):
        # host0 is gone (OSD 0 failed, 3 and 6 out): shard 0 has no host to go to
        state = recovery_state({"1.0": ([NONE, 1, 2], [NONE, 1, 2], "active+undersized+degraded", [])},
                               hosts=self.THREE_HOSTS)
        for osd_id in (3, 6):
            state["osds"][osd_id]["in"] = 0
        _, report = coral.recovery_pins(state)
        assert report["no_domain"][1]["shards"] == 1 and report["no_domain"][1]["domains"] == 2
        assert report["waiting"] == 0
        coral.announce_blockers(report, state)
        out = capsys.readouterr().out
        assert "only 2 host(s) have OSDs that are up and in" in out and "grows by a host" in out

    def test_waiting_for_the_osd_to_be_marked_out(self):
        # OSD 0 is down but still in, and host0 has other OSDs: Ceph just hasn't moved the shard yet
        state = recovery_state({"1.0": ([NONE, 1, 2], [NONE, 1, 2], "active+undersized+degraded", [])},
                               hosts=self.THREE_HOSTS)
        state["osds"][0]["in"] = 1
        _, report = coral.recovery_pins(state)
        assert report["waiting"] == 1 and report["no_domain"] == {} and report["no_room"] == {}

    def full_host0(self, others_used):
        # Ceph rebuilds shard 0 on OSD 3; host0's OSDs (3, 6) can't take another 0.5 GiB
        state = recovery_state({"1.0": ([3, 1, 2], [NONE, 1, 2], DEGRADED, [])}, hosts=self.THREE_HOSTS)
        for osd_id in (3, 6):
            state["osds"][osd_id]["used"] = int(8.8 * GiB)
        for osd_id in (1, 2, 4, 5, 7):
            state["osds"][osd_id]["used"] = int(others_used * GiB)
        return state

    def test_needs_capacity(self, capsys):
        # every PG uses every host, so only host0 could make room, and it's full
        state = self.full_host0(2)
        _, report = coral.recovery_pins(state)
        assert report["no_room"][1]["osds"] == {3, 6} and report["no_room"][1]["bytes"] == GiB / 2
        assert report["blocking"] == {3, 6} and report["relief"] == set()
        coral.announce_blockers(report, state)
        out = capsys.readouterr().out
        assert "osd.3, osd.6, which would pass backfillfull (90%)" in out
        assert "until about 568.9 MiB of capacity is added for this pool in host0, or the failed OSDs" in out

    def test_room_elsewhere_lets_balancing_through(self, capsys):
        # One host per OSD: shard 0 can go to OSDs 3-7, which are all full,
        # but 1 and 2 have room, so moving other data off 3-7 makes space
        state = recovery_state({"1.0": ([5, 1, 2], [NONE, 1, 2], DEGRADED, [])})
        for osd_id in (3, 4, 5, 6, 7):
            state["osds"][osd_id]["used"] = int(8.8 * GiB)
        _, report = coral.recovery_pins(state)
        assert report["blocking"] == {3, 4, 5, 6, 7} and report["relief"] == {1}
        coral.announce_blockers(report, state)
        assert "coral lets balancing moves through" in capsys.readouterr().out
        # not enough room on 1 and 2 either: only expansion helps
        for osd_id in (1, 2):
            state["osds"][osd_id]["used"] = int(8.45 * GiB)
        _, report = coral.recovery_pins(state)
        assert report["relief"] == set()

    def test_moves_off_full_osds_are_not_pinned(self):
        state = recovery_state({"1.1": ([5, 6, 7], [1, 2, 3], "active+remapped+backfill_wait", []),
                                "1.2": ([5, 6, 7], [2, 3, 4], "active+remapped+backfill_wait", []),
                                "1.3": ([1, 6, 7], [5, 2, 3], "active+remapped+backfill_wait", [])})
        pins, _ = coral.recovery_pins(state, relief_from={1})
        assert set(pins) == {"1.2", "1.3"}      # 1.3 moves onto OSD 1, not off it

    def test_relief_round_sends_only_moves_off_blocking_osds(self, logger):
        state = recovery_state({"1.3": ([6, 2, 3], [6, 2, 3], "active+clean", []),
                                "1.4": ([4, 5, 2], [4, 5, 2], "active+clean", []),
                                "1.5": ([1, 4, 5], [1, 4, 5], "active+clean", [])})
        plan = {"1.3": [1, 2, 3], "1.4": [1, 5, 2], "1.5": [6, 4, 5]}
        osd_dump = {"crush_version": 1, "nearfull_ratio": 0.85,
                    "osds": [{"osd": o, "up": 1, "in": 1, "weight": 1.0} for o in range(1, 8)],
                    "pools": [{"pool": 1, "pg_num": 3, "size": 3, "crush_rule": 0}]}
        relief = {"osds": {6, 7}, "plan": plan, "fingerprint": coral.plan_fingerprint(osd_dump)}
        report = {"relief": {1}, "blocking": {6, 7}}
        cluster = MagicMock()
        cluster.mon_command.return_value = (0, b"", "")
        started = coral.relief_round(cluster, osd_dump, state, report, relief, logger, max_backfills=2)
        sent = [json.loads(c.args[0]) for c in cluster.mon_command.call_args_list]
        assert started == 1 and [(c["pgid"], c["id"]) for c in sent] == [("1.3", [6, 1])]

    def test_dry_run_shows_recovery_instead_of_a_plan(self, logger, capsys):
        from types import SimpleNamespace
        args = SimpleNamespace(interval=60, preview_pgs=False)
        osd_dump = {**OSD_DUMP, "osds": [{"osd": 0, "up": 1, "in": 1, "weight": 1.0},
                                          {"osd": 1, "up": 1, "in": 1, "weight": 1.0}]}
        pg_dump = {"pg_map": {**PG_DUMP["pg_map"], "pg_stats": [
            {**PG_DUMP["pg_map"]["pg_stats"][0], "state": "active+undersized+degraded+remapped+backfill_wait"}]}}
        cluster = make_mock_cluster({"osd dump": osd_dump, "pg dump": pg_dump})
        cluster.mgr_command.return_value = (0, b'{"active": false}', "")
        coral.run_coral(cluster, args, False, True, logger)
        out = capsys.readouterr().out
        assert "1 PG(s) are degraded or undersized" in out and "With --apply, coral puts" in out
        assert "ceph osd rm-pg-upmap-items 1.0" in out
        assert "for recovery" in out and "PG(s) to change" not in out

    def test_hold_waits_for_recovery(self, logger):
        stats = {**PG_DUMP["pg_map"]["pg_stats"][0], "state": "active+undersized+degraded+remapped+backfill_wait"}
        pg_dump = {"pg_map": {**PG_DUMP["pg_map"], "pg_stats": [stats]}}
        cluster = make_mock_cluster({"pg dump": pg_dump})
        cluster.mgr_command.return_value = (0, b'{"active": false}', "")
        def sleep(_):
            stats.update(state="active+clean", up=[0])     # recovered
            sleeps.append(_)
        sleeps = []
        coral.hold_in_place(cluster, 30, logger, sleep=sleep)
        assert sleeps == [30]
        sent = [json.loads(c.args[0]) for c in cluster.mon_command.call_args_list]
        assert [c["prefix"] for c in sent if "upmap" in c["prefix"]] == ["osd rm-pg-upmap-items"]


class TestPgSplitSuggestions:
    @staticmethod
    def state(num_bytes=GiB, pg_num_target=4, autoscale="off"):
        """Pool 1: 4 replicated PGs of num_bytes on eight 10 GiB OSDs (3 PG shards on 1.5 OSDs on average)."""
        state = make_state({o: (0, 3) for o in range(8)},
                           {f"1.{i}": ([i % 8, (i + 1) % 8, (i + 2) % 8], []) for i in range(4)})
        for pg in state["pgs"].values():
            pg["num_bytes"] = num_bytes
        osd_dump = {"pools": [{"pool": 1, "pool_name": "p", "pg_num": 4, "pg_num_target": pg_num_target,
                               "pg_autoscale_mode": autoscale}]}
        return state, osd_dump

    def test_suggests_pg_num_for_one_percent_pgs(self):
        state, osd_dump = self.state()      # 1 GiB PG shards on 10 GiB drives: 10%
        [s] = coral.pg_split_suggestions(state, osd_dump)
        assert (s["pool_id"], s["pg_num"], s["suggested"], s["capped"]) == (1, 4, 64, False)
        assert s["fraction"] == pytest.approx(0.1) and s["new_fraction"] == pytest.approx(0.1 * 4 / 64)

    def test_measured_against_the_smallest_in_drive(self):
        state, osd_dump = self.state()
        state["osds"][7]["size"] = 5 * GiB
        [s] = coral.pg_split_suggestions(state, osd_dump)
        assert s["fraction"] == pytest.approx(0.2) and s["suggested"] == 128
        state["osds"][7]["in"] = 0          # an out OSD doesn't count
        assert coral.pg_split_suggestions(state, osd_dump)[0]["fraction"] == pytest.approx(0.1)

    def test_small_pgs_are_fine(self):
        state, osd_dump = self.state(num_bytes=GiB // 50)      # 2%
        assert coral.pg_split_suggestions(state, osd_dump) == []

    def test_a_split_in_progress_is_judged_at_its_target(self):
        state, osd_dump = self.state(pg_num_target=64)
        assert coral.pg_split_suggestions(state, osd_dump) == []
        state, osd_dump = self.state(pg_num_target=8)          # 5% even after this split
        assert coral.pg_split_suggestions(state, osd_dump)[0]["pg_num"] == 8

    def test_capped_by_mon_max_pg_per_osd(self):
        state, osd_dump = self.state()
        # 1.5 shards per OSD now; pg_num 32 makes it 12, 64 would make it 24
        [s] = coral.pg_split_suggestions(state, osd_dump, max_pg_per_osd=20)
        assert s["suggested"] == 32 and s["capped"]
        [s] = coral.pg_split_suggestions(state, osd_dump, max_pg_per_osd=2)
        assert s["suggested"] is None

    def test_mon_max_pg_per_osd_from_config(self):
        assert coral.mon_max_pg_per_osd([]) == 250
        assert coral.mon_max_pg_per_osd([config_entry("global", "mon_max_pg_per_osd", 300)]) == 300
        assert coral.mon_max_pg_per_osd([config_entry("mon", "mon_max_pg_per_osd", 400),
                                         config_entry("global", "mon_max_pg_per_osd", 300)]) == 400

    def test_message(self, capsys):
        state, osd_dump = self.state(autoscale="on")
        coral.announce_pg_splits(coral.pg_split_suggestions(state, osd_dump))
        out = capsys.readouterr().out
        assert "1 pool(s) have PGs too large to balance well" in out and "more than 3% of the smallest drive" in out
        assert "pool 'p' (1): 4 PGs of 1.0 GiB per shard, 10.0% of a 10.0 GiB drive -> pg_num 64 (0.6%) " \
               "(the PG autoscaler is on for this pool and would shrink it back: first run " \
               "'ceph osd pool set p pg_autoscale_mode warn'): --split p:64" in out
        assert "With --split POOL:PG_NUM, coral starts the split" in out
        coral.announce_pg_splits(coral.pg_split_suggestions(state, osd_dump, max_pg_per_osd=20), 20)
        assert "as far as mon_max_pg_per_osd (20) allows" in capsys.readouterr().out
        coral.announce_pg_splits(coral.pg_split_suggestions(state, osd_dump, max_pg_per_osd=2), 2)
        assert "can't be split without passing mon_max_pg_per_osd (2)" in capsys.readouterr().out
        coral.announce_pg_splits([])
        assert capsys.readouterr().out == ""

    def test_split_goals(self):
        state, osd_dump = self.state()
        osd_dump["pools"][0].update(pg_num=4, options={})
        assert coral.parse_split_goals(["p:64"], osd_dump, state) == {1: 64}
        assert coral.parse_split_goals(["1:64"], osd_dump, state) == {1: 64}
        for spec, error in (("p", "expected POOL:PG_NUM"), ("q:64", "no pool 'q'"), ("p:4", "splitting needs more"),
                            ("p:2", "splitting needs more")):
            with pytest.raises(coral.PreflightError, match=error):
                coral.parse_split_goals([spec], osd_dump, state)
        # 1.5 PG shards per OSD now; 64 PGs would be 24
        with pytest.raises(coral.PreflightError, match="average 24 PG shards, past mon_max_pg_per_osd \\(20\\)"):
            coral.parse_split_goals(["p:64"], osd_dump, state, max_pg_per_osd=20)
        # two splits share the budget: 32 PGs make it 12, then another 32 on the same OSDs 22.5
        state["pools"][2] = {**state["pools"][1], "name": "q", "pgs": 4}
        osd_dump["pools"].append({**osd_dump["pools"][0], "pool": 2, "pool_name": "q"})
        assert coral.parse_split_goals(["p:32"], osd_dump, state, max_pg_per_osd=20) == {1: 32}
        with pytest.raises(coral.PreflightError, match="with the other splits"):
            coral.parse_split_goals(["p:32", "q:32"], osd_dump, state, max_pg_per_osd=20)
        del state["pools"][2], osd_dump["pools"][1]
        with pytest.raises(coral.PreflightError, match="is merging"):
            coral.parse_split_goals(["p:64"], osd_dump, state, merge_goals={1: 2})
        osd_dump["pools"][0]["options"] = {"pg_num_max": 32}
        with pytest.raises(coral.PreflightError, match="pg_num_max 32"):
            coral.parse_split_goals(["p:64"], osd_dump, state)
        osd_dump["pools"][0].update(options={}, pg_autoscale_mode="on")
        with pytest.raises(coral.PreflightError, match="autoscaler is on"):
            coral.parse_split_goals(["p:64"], osd_dump, state)

    def test_start_splits(self, logger, capsys):
        osd_dump = {"pools": [split_pool(1, pg_num=8, pg_num_target=8)]}
        cluster = MagicMock()
        cluster.mon_command.return_value = (0, b"", "")
        started = coral.start_splits(cluster, osd_dump, {1: 64}, False, logger)
        assert started[1]["pg_num_target"] == 64 and set(coral.splitting_pools({"pools": list(started.values())})) == {1}
        cmd = json.loads(cluster.mon_command.call_args.args[0])
        assert (cmd["prefix"], cmd["pool"], cmd["var"], cmd["val"]) == ("osd pool set", "pool1", "pg_num", "64")
        # the dry run sends nothing
        cluster.reset_mock()
        coral.start_splits(cluster, osd_dump, {1: 64}, True, logger)
        assert cluster.mon_command.call_count == 0
        # not a power of two: a warning; refused by the mons: an error
        cluster.mon_command.return_value = (-34, b"", "pg_num 48 size 3 would mean too many PGs")
        with pytest.raises(coral.CephCommandError, match="was refused"):
            coral.start_splits(cluster, osd_dump, {1: 48}, False, logger)
        assert "48 isn't a power of two" in capsys.readouterr().out

    def test_dry_run_shows_the_split(self, logger, capsys):
        from types import SimpleNamespace
        osd_dump = {**OSD_DUMP, "osds": [{"osd": 0, "up": 1, "in": 1, "weight": 1.0},
                                          {"osd": 1, "up": 1, "in": 1, "weight": 1.0}]}
        cluster = make_mock_cluster({"osd dump": osd_dump})
        cluster.mgr_command.return_value = (0, b'{"active": false}', "")
        args = SimpleNamespace(interval=60, preview_pgs=False, split=["rbd:256"])
        coral.run_coral(cluster, args, False, True, logger)
        out = capsys.readouterr().out
        assert "pool 'rbd' (1): pg_num 128/256" in out and "With --apply, coral speeds up the split" in out
        assert "# Start the split(s):\nceph osd pool set rbd pg_num 256" in out and "PG(s) to change" not in out
        assert not [c for c in cluster.mon_command.call_args_list if json.loads(c.args[0])["prefix"] == "osd pool set"]

    def test_shown_even_in_preview(self, logger, capsys):
        from types import SimpleNamespace
        osd_dump = {**OSD_DUMP, "osds": [{"osd": 0, "up": 1, "in": 1, "weight": 1.0},
                                          {"osd": 1, "up": 1, "in": 1, "weight": 1.0}],
                    "pools": [{**OSD_DUMP["pools"][0], "pg_num": 1, "size": 2}]}
        cluster = make_mock_cluster({"osd dump": osd_dump})
        cluster.mgr_command.return_value = (0, b'{"active": false}', "")
        coral.run_coral(cluster, SimpleNamespace(interval=60, preview_pgs=False), True, True, logger)
        assert "SUGGESTION: 1 pool(s) have PGs too large" in capsys.readouterr().out


class FakeMergingCluster:
    """One EC pool (3 shards, failure domain osd) with a mgr that merges like
    Ceph's: pgp_num drops a step at a time while nothing is misplaced, and
    the PG at pg_num - 1 merges into its parent only once both are clean on
    the same OSDs and the parent has no upmap items. A PG whose up set
    changes backfills for one round."""

    def __init__(self, pg_num, upmaps=None):
        self.pg_num = self.pg_num_target = self.pgp_num = pg_num
        self.base = {ps: [(ps * 3) % 12, (ps * 3 + 1) % 12, (ps * 3 + 2) % 12] for ps in range(pg_num)}
        self.upmaps = {ps: list((upmaps or {}).get(ps, [])) for ps in range(pg_num)}
        self.acting = {ps: self.up(ps) for ps in range(pg_num)}
        self.busy = set()
        self.commands = []          # (ps, up before, up after, acting)
        self.misplaced_by_pgp = 0   # PGs a pgp_num step left misplaced
        self.blocked = 0            # rounds a merge waited for colocation

    def raw(self, ps):
        mask = (1 << (self.pgp_num - 1).bit_length()) - 1
        seed = ps & mask
        return list(self.base[seed if seed < self.pgp_num else seed & (mask >> 1)])

    def up(self, ps):
        return coral.apply_upmap_items(self.raw(ps), self.upmaps[ps], all_in)

    def tick(self):
        for ps in list(self.busy):
            self.acting[ps] = self.up(ps)
        self.busy = {ps for ps in range(self.pg_num) if self.up(ps) != self.acting[ps]}
        if self.pgp_num > self.pg_num_target and not self.busy:
            self.pgp_num -= 1
            moved = {ps for ps in range(self.pg_num) if self.up(ps) != self.acting[ps]}
            self.misplaced_by_pgp += len(moved)
            self.busy |= moved
        if self.pg_num > self.pgp_num:
            source = self.pg_num - 1
            parent = coral.merge_parent(source)
            if (source not in self.busy and parent not in self.busy and not self.upmaps[parent]
                    and self.acting[source] == self.acting[parent] == self.up(parent)):
                self.pg_num -= 1
                del self.upmaps[source], self.acting[source]
            else:
                self.blocked += 1

    def mgr_command(self, cmd_json, inbuf, timeout=5):
        return 0, b'{"active": false}', ""

    def mon_command(self, cmd_json, inbuf, timeout=5):
        cmd = json.loads(cmd_json)
        prefix = cmd["prefix"]
        if prefix == "osd dump":
            return 0, json.dumps({
                "crush_version": 1, "flags": "",
                "osds": [{"osd": o, "up": 1, "in": 1, "weight": 1.0} for o in range(12)],
                "pools": [{"pool": 1, "pool_name": "p", "type": 3, "size": 3, "crush_rule": 0,
                           "pg_num": self.pg_num, "pg_num_target": self.pg_num_target,
                           "pg_placement_num": self.pgp_num, "pg_placement_num_target": self.pg_num_target,
                           "pg_autoscale_mode": "off", "options": {}}],
                "pg_upmap_items": [{"pgid": f"1.{ps:x}", "mappings": [{"from": f, "to": t} for f, t in items]}
                                   for ps, items in self.upmaps.items() if items]}).encode(), ""
        if prefix == "pg dump":
            self.tick()
            return 0, json.dumps({"pg_ready": True, "pg_stats": [
                {"pgid": f"1.{ps:x}", "up": self.up(ps), "acting": self.acting[ps], "acting_primary": self.acting[ps][0],
                 "state": "active+remapped+backfilling" if ps in self.busy else "active+clean"}
                for ps in range(self.pg_num)]}).encode(), ""
        if prefix in ("osd pg-upmap-items", "osd rm-pg-upmap-items"):
            ps = coral.pg_seed(cmd["pgid"])
            ids = cmd.get("id", [])
            before = self.up(ps)
            self.upmaps[ps] = list(zip(ids[::2], ids[1::2]))
            self.commands.append((ps, before, self.up(ps), list(self.acting[ps])))
            if self.up(ps) != self.acting[ps]:
                self.busy.add(ps)
            return 0, b"", ""
        if prefix == "osd pool set":
            assert cmd["var"] == "pg_num"
            self.pg_num_target = int(cmd["val"])
            self.commands.append(("pg_num", int(cmd["val"])))
            return 0, b"", ""
        raise AssertionError(prefix)


class TestMerging:
    def test_lineage(self):
        assert coral.merge_parent(0xff) == 0x7f and coral.merge_parent(0x7f) == 0x3f and coral.merge_parent(11) == 3
        # 0x7f can't move until 0xff has merged into it
        assert coral.merge_ready(0xff, 256) and not coral.merge_ready(0x7f, 256) and coral.merge_ready(0x7f, 255)
        assert coral.merge_stage(256, 64) == 128 and coral.merge_stage(128, 64) == 64
        assert coral.merge_stage(200, 64) == 72 and coral.merge_stage(256, 200) == 200

    def test_merges_in_stages_without_misplacing_anything(self, logger):
        # PG 1.3 is a merge target with an upmap item; it has to go
        fake = FakeMergingCluster(8, upmaps={3: [(9, 0)]})
        rounds = []
        def sleep(_):
            rounds.append(_)
            assert len(rounds) < 200, "merge never finished"
        coral.hold_in_place(fake, 60, logger, sleep=sleep, merge_goals={1: 2})
        assert (fake.pg_num, fake.pgp_num) == (2, 2)
        # coral lowered pg_num itself, a stage at a time
        assert [c[1] for c in fake.commands if c[0] == "pg_num"] == [4, 2]
        # every data move was one shard; pgp_num steps never left anything misplaced
        for c in fake.commands:
            if c[0] != "pg_num":
                ps, before, after, acting = c
                moved = [i for i in range(3) if after[i] != acting[i] and after[i] != before[i]]
                assert len(moved) <= 1, c
        assert fake.misplaced_by_pgp == 0
        assert all(not items for items in fake.upmaps.values())
        assert rounds and set(rounds) == {coral.SPLIT_INTERVAL}

    def test_helps_a_merge_someone_else_started(self, logger):
        fake = FakeMergingCluster(4, upmaps={1: [(3, 7)]})
        fake.pg_num_target = 2
        coral.hold_in_place(fake, 60, logger, sleep=lambda s: None)
        assert fake.pg_num == 2 and not [c for c in fake.commands if c[0] == "pg_num"]

    def test_merge_goals(self):
        dump = {"pools": [split_pool(1, pg_num=256, pg_num_target=256, pgp_num=256, pgp_num_target=256),
                          split_pool(2, pg_num=64, pg_num_target=32, pgp_num=64, pgp_num_target=32)]}
        assert coral.parse_merge_goals(["pool1:64"], dump) == {1: 64}
        assert coral.parse_merge_goals(["1:64"], dump) == {1: 64}
        assert coral.merge_goals_left(dump, {1: 64}) == {1: 64, 2: 32}
        for spec, error in (("pool1", "expected POOL:PG_NUM"), ("nope:64", "no pool 'nope'"),
                            ("pool1:256", "merging needs fewer"), ("pool2:16", "already merging to 32")):
            with pytest.raises(coral.PreflightError, match=error):
                coral.parse_merge_goals([spec], dump)
        dump["pools"][0]["pg_autoscale_mode"] = "on"
        with pytest.raises(coral.PreflightError, match="autoscaler is on"):
            coral.parse_merge_goals(["pool1:64"], dump)
        dump["pools"][0].update(pg_autoscale_mode="warn", options={"pg_num_min": 128})
        with pytest.raises(coral.PreflightError, match="pg_num_min 128"):
            coral.parse_merge_goals(["pool1:64"], dump)

    def test_dry_run_shows_the_merge(self, logger, capsys):
        from types import SimpleNamespace
        osd_dump = {**OSD_DUMP, "osds": [{"osd": 0, "up": 1, "in": 1, "weight": 1.0},
                                          {"osd": 1, "up": 1, "in": 1, "weight": 1.0}]}
        cluster = make_mock_cluster({"osd dump": osd_dump})
        cluster.mgr_command.return_value = (0, b'{"active": false}', "")
        args = SimpleNamespace(interval=60, preview_pgs=False, merge=["rbd:64"])
        coral.run_coral(cluster, args, False, True, logger)
        out = capsys.readouterr().out
        assert "pool 'rbd' (1): pg_num 128 -> 64" in out and "With --apply, coral runs the merge(s)" in out
        assert "coral lowers pg_num itself" in out and "PG(s) to change" not in out
        assert "# pool 'rbd' (1): pg_num 128 -> 64, pgp_num 128; merging down to 64 next" in out


class FakeDomainCluster:
    """4 racks x 2 hosts x 2 OSDs and one 3x replicated pool, with a mon
    that checks upmap items against the pool rule's failure domain, a
    pseudo-CRUSH that honors it, norebalance, and PG stats that report a
    new osdmap epoch one poll late. A PG whose up set changes backfills
    for a round (not while norebalance is set)."""

    def __init__(self, pg_num=16, rule_type="host", size=3):
        self.osds = list(range(16))
        self.bucket = {"rack": {o: f"rack{o // 4}" for o in self.osds},
                       "host": {o: f"host{o // 2}" for o in self.osds}, "osd": {o: o for o in self.osds}}
        self.rules = {0: ("replicated_host", "host"), 1: ("replicated_rack", "rack")}
        self.rule = 0 if rule_type == "host" else 1
        self.size, self.pg_num = size, pg_num
        self.upmaps = {ps: [] for ps in range(pg_num)}
        self.acting = {ps: self.up(ps) for ps in range(pg_num)}
        self.flags = set()
        self.epoch = self.reported = 100
        self.busy = set()
        self.commands = []          # (ps, up before, up after, acting)
        self.rejected = 0

    def raw(self, ps):
        fd = self.rules[self.rule][1]
        chosen, used = [], set()
        for o in sorted(self.osds, key=lambda o: ((o * 5 + ps * 11) % 16, o)):
            if self.bucket[fd][o] not in used:
                chosen.append(o)
                used.add(self.bucket[fd][o])
            if len(chosen) == self.size:
                break
        return chosen

    def up(self, ps, items=None):
        return coral.apply_upmap_items(self.raw(ps), self.upmaps[ps] if items is None else items, all_in)

    def valid(self, up):
        fd = self.rules[self.rule][1]
        return len({self.bucket[fd][o] for o in up}) == len(up)

    def tick(self):
        self.reported = self.epoch
        for ps in range(self.pg_num):
            if self.up(ps) != self.acting[ps]:
                if "norebalance" in self.flags:
                    self.busy.add(ps)
                elif ps in self.busy:
                    self.acting[ps] = self.up(ps)
                    self.busy.discard(ps)
                else:
                    self.busy.add(ps)
            else:
                self.busy.discard(ps)

    def mgr_command(self, cmd_json, inbuf, timeout=5):
        return 0, b'{"active": false}', ""

    def pg_stats(self, full):
        stats = []
        for ps in range(self.pg_num):
            busy = self.up(ps) != self.acting[ps]
            pg = {"pgid": f"1.{ps:x}", "up": self.up(ps), "acting": self.acting[ps], "acting_primary": self.acting[ps][0],
                  "state": "active+remapped+backfilling" if busy else "active+clean", "reported_epoch": self.reported}
            if full:
                pg["stat_sum"] = {"num_bytes": GiB}
            stats.append(pg)
        return stats

    def mon_command(self, cmd_json, inbuf, timeout=5):
        cmd = json.loads(cmd_json)
        prefix = cmd["prefix"]
        reply = None
        if prefix == "osd dump":
            reply = {"epoch": self.epoch, "crush_version": 1, "flags": ",".join(sorted(self.flags)),
                     "nearfull_ratio": 0.85, "backfillfull_ratio": 0.9, "full_ratio": 0.95,
                     "osds": [{"osd": o, "up": 1, "in": 1, "weight": 1.0} for o in self.osds],
                     "pools": [{"pool": 1, "pool_name": "p", "type": 1, "size": self.size, "crush_rule": self.rule,
                                "pg_num": self.pg_num, "pg_num_target": self.pg_num, "pg_placement_num": self.pg_num,
                                "pg_autoscale_mode": "off", "options": {}}],
                     "pg_upmap_items": [{"pgid": f"1.{ps:x}", "mappings": [{"from": f, "to": t} for f, t in items]}
                                        for ps, items in self.upmaps.items() if items],
                     "erasure_code_profiles": {}}
        elif prefix == "pg dump":
            self.tick()
            if cmd.get("dumpcontents") == ["pgs_brief"]:
                reply = {"pg_ready": True, "pg_stats": self.pg_stats(False)}
            else:
                reply = {"pg_map": {"pg_stats": self.pg_stats(True),
                                    "osd_stats": [{"osd": o, "kb": 100 * 1024 * 1024, "kb_used": 10 * 1024 * 1024}
                                                  for o in self.osds]}}
        elif prefix == "pg ls-by-pool":
            self.tick()
            reply = {"pg_ready": True, "pg_stats": self.pg_stats(True)}
        elif prefix == "osd crush rule dump":
            reply = [{"rule_id": rid, "rule_name": name, "type": 1,
                      "steps": [{"op": "take", "item_name": "default"},
                                {"op": "chooseleaf_firstn", "num": 0, "type": fd}, {"op": "emit"}]}
                     for rid, (name, fd) in self.rules.items()]
        elif prefix == "osd crush tree":
            nodes = [{"id": -1, "name": "default", "type": "root", "children": [-10 - r for r in range(4)]}]
            nodes += [{"id": -10 - r, "name": f"rack{r}", "type": "rack", "children": [-20 - 2 * r, -21 - 2 * r]}
                      for r in range(4)]
            nodes += [{"id": -20 - h, "name": f"host{h}", "type": "host", "children": [2 * h, 2 * h + 1]}
                      for h in range(8)]
            nodes += [{"id": o, "name": f"osd.{o}", "type": "osd", "children": [], "crush_weight": 1.0,
                       "device_class": "hdd"} for o in self.osds]
            reply = {"nodes": nodes}
        elif prefix == "config dump":
            reply = []
        elif prefix == "pg stat":
            reply = {"pg_ready": True, "pg_summary": {"num_pgs": self.pg_num, "misplaced_ratio": 0.0}}
        elif prefix in ("osd pg-upmap-items", "osd rm-pg-upmap-items"):
            ps = coral.pg_seed(cmd["pgid"])
            ids = cmd.get("id", [])
            items = list(zip(ids[::2], ids[1::2]))
            if not self.valid(self.up(ps, items)):
                self.rejected += 1      # the mon cancels items that break the rule
                return -22, b"", "invalid"
            before = self.up(ps)
            self.upmaps[ps] = items
            self.commands.append((ps, before, self.up(ps), list(self.acting[ps])))
            self.epoch += 1
            return 0, b"", ""
        elif prefix == "osd crush rule create-replicated":
            self.rules[max(self.rules) + 1] = (cmd["name"], cmd["type"])
            self.epoch += 1
            return 0, b"", ""
        elif prefix in ("osd set", "osd unset"):
            (self.flags.add if prefix == "osd set" else self.flags.discard)(cmd["key"])
            self.commands.append((prefix, cmd["key"]))
            self.epoch += 1
            return 0, b"", ""
        elif prefix == "osd pool set" and cmd["var"] == "crush_rule":
            self.rule = next(rid for rid, (name, _) in self.rules.items() if name == cmd["val"])
            for ps in range(self.pg_num):       # the mon drops items the new rule won't allow
                if not self.valid(self.up(ps)):
                    self.upmaps[ps] = []
            self.commands.append(("crush_rule", cmd["val"]))
            self.epoch += 1
            return 0, b"", ""
        else:
            raise AssertionError(prefix)
        return 0, json.dumps(reply).encode(), ""


class TestFailureDomainChange:
    @staticmethod
    def setup(fake, fd_specs=(), rule_specs=()):
        state = coral.get_cluster_state(fake, MagicMock())
        osd_dump = json.loads(fake.mon_command('{"prefix": "osd dump"}', b"")[1])
        return state, coral.parse_domain_goals(list(fd_specs), list(rule_specs), osd_dump, state)

    def run(self, fake, goals, state, logger):
        rounds = []
        def sleep(_):
            rounds.append(_)
            assert len(rounds) < 300, "never finished"
        coral.hold_in_place(fake, 60, logger, sleep=sleep, domain_goals=goals, osds=state["osds"],
                            pool_osds=coral.pool_rule_osds(state), failure_domains=coral.pool_failure_domains(state))
        return rounds

    def test_host_to_rack(self, logger):
        fake = FakeDomainCluster()
        assert any(not len({o // 4 for o in fake.up(ps)}) == 3 for ps in range(16))    # some PGs share a rack
        state, goals = self.setup(fake, fd_specs=["p:rack"])
        assert goals[1]["create"] and goals[1]["rule_name"] == "p-rack"
        self.run(fake, goals, state, logger)
        assert fake.rules[fake.rule] == ("p-rack", "rack")
        assert fake.rejected == 0
        for c in fake.commands:
            if isinstance(c[0], int):
                ps, before, after, acting = c
                assert sum(1 for i in range(3) if after[i] != acting[i] and after[i] != before[i]) <= 1, c
        # norebalance only around the switch, and nothing moved while it was set
        flags = [c for c in fake.commands if c[0] in ("osd set", "osd unset", "crush_rule")]
        assert flags == [("osd set", "norebalance"), ("crush_rule", "p-rack"), ("osd unset", "norebalance")]
        assert "norebalance" not in fake.flags
        # every PG is pinned where its data is, valid under the new rule
        for ps in range(16):
            assert fake.up(ps) == fake.acting[ps] and len({o // 4 for o in fake.up(ps)}) == 3

    def test_rack_to_host_needs_no_moves(self, logger):
        fake = FakeDomainCluster(rule_type="rack")
        state, goals = self.setup(fake, rule_specs=["p:replicated_host"])
        assert not goals[1]["create"]
        self.run(fake, goals, state, logger)
        assert fake.rule == 0 and fake.rejected == 0
        # only pins: replicas keep their OSDs (maybe in another order), so no data moves
        assert not [c for c in fake.commands if isinstance(c[0], int) and set(c[2]) != set(c[3])]
        assert all(fake.up(ps) == fake.acting[ps] for ps in range(16))

    def test_switch_leaves_an_existing_norebalance_and_unsets_its_own_on_interrupt(self, logger):
        fake = FakeDomainCluster(rule_type="rack")
        state, goals = self.setup(fake, rule_specs=["p:replicated_host"])
        fake.flags.add("norebalance")
        coral.switch_rule(fake, 1, goals[1], logger, sleep=lambda s: None)
        assert "norebalance" in fake.flags and ("osd unset", "norebalance") not in fake.commands
        fake = FakeDomainCluster(rule_type="rack")
        state, goals = self.setup(fake, rule_specs=["p:replicated_host"])
        def interrupt(_):
            raise KeyboardInterrupt
        with pytest.raises(KeyboardInterrupt):
            coral.switch_rule(fake, 1, goals[1], logger, sleep=interrupt)
        assert "norebalance" not in fake.flags

    def test_refusals(self):
        fake = FakeDomainCluster()
        state = coral.get_cluster_state(fake, MagicMock())
        osd_dump = json.loads(fake.mon_command('{"prefix": "osd dump"}', b"")[1])
        def refuse(fd=(), rules=(), match="", **kwargs):
            with pytest.raises(coral.PreflightError, match=match):
                coral.parse_domain_goals(list(fd), list(rules), osd_dump, state, **kwargs)
        refuse(fd=["p"], match="expected POOL:TYPE")
        refuse(fd=["q:rack"], match="no pool 'q'")
        refuse(fd=["p:host"], match="already uses failure domain host")
        refuse(fd=["p:row"], match="no CRUSH buckets of type 'row'")
        refuse(rules=["p:nope"], match="no CRUSH rule 'nope'")
        refuse(rules=["p:replicated_host"], match="already uses rule")
        refuse(fd=["p:rack"], busy_pools={1}, match="splitting or merging")
        # 5 copies can't go in 4 racks
        osd_dump["pools"][0]["size"] = state["pools"][1]["size"] = 5
        refuse(fd=["p:rack"], match="needs 5 racks .* only 4")
        osd_dump["pools"][0]["size"] = state["pools"][1]["size"] = 3
        # a nearly full rack can't take its third of the pool
        for o in range(4):
            state["osds"][o]["used"] = int(state["osds"][o]["size"] * 0.93)
        refuse(fd=["p:rack"], match="rack0 would pass backfillfull")

    def test_dry_run(self, logger, capsys):
        from types import SimpleNamespace
        fake = FakeDomainCluster()
        args = SimpleNamespace(interval=60, preview_pgs=False, failure_domain=["p:rack"])
        coral.run_coral(fake, args, False, True, logger)
        out = capsys.readouterr().out
        assert "pool 'p' (1): host -> rack (rule 'p-rack', which coral creates)" in out
        assert "ceph osd crush rule create-replicated p-rack default rack\nceph osd set norebalance\n" \
               "ceph osd pool set p crush_rule p-rack" in out
        assert "PG(s) to change" not in out and fake.rule == 0 and not fake.flags


def split_pool(pool_id=1, pg_num=8, pg_num_target=8, pgp_num=8, pgp_num_target=8, pool_type=1):
    return {"pool": pool_id, "pool_name": f"pool{pool_id}", "type": pool_type, "size": 3, "crush_rule": 0,
            "pg_num": pg_num, "pg_num_target": pg_num_target,
            "pg_placement_num": pgp_num, "pg_placement_num_target": pgp_num_target}


class TestSplitHolds:
    def test_splitting_pools(self):
        dump = {"pools": [
            split_pool(1, pg_num=8, pg_num_target=16, pgp_num=8, pgp_num_target=16),     # splitting
            split_pool(2, pg_num=16, pg_num_target=16, pgp_num=10, pgp_num_target=16),   # pgp catching up
            split_pool(3, pg_num=16, pg_num_target=8, pgp_num=8, pgp_num_target=8),      # merging
            split_pool(4, pg_num=16, pg_num_target=16, pgp_num=8, pgp_num_target=8),     # pgp held low on purpose
            split_pool(5),
        ]}
        assert set(coral.splitting_pools(dump)) == {1, 2}

    def test_pin_matches_acting(self):
        pg = stepping_pg([3, 4, 5], acting=[0, 1, 2], state="active+remapped+backfilling")
        items = coral.pin_items(pg, False, all_in)
        assert coral.apply_upmap_items([3, 4, 5], items, all_in) == [0, 1, 2]

    def test_replicated_pin_keeps_shared_members_in_place(self):
        # OSD 0 is in both sets; only 4 and 5 need mapping back
        pg = stepping_pg([0, 4, 5], acting=[1, 0, 2], state="active+remapped+backfill_wait")
        assert coral.pin_items(pg, True, all_in) == [(4, 1), (5, 2)]

    def test_pin_accounts_for_existing_items(self):
        # raw [0, 1, 6]; an item sends 6 -> 7, while the data is still on 6 and 1 -> 8 is new
        pg = stepping_pg([0, 8, 7], acting=[0, 1, 6], upmaps=[(1, 8), (6, 7)], state="active+remapped+backfilling")
        assert coral.pin_items(pg, False, all_in) == []     # i.e. remove the PG's items

    def test_pin_skips(self):
        remapped = "active+remapped+backfilling"
        assert coral.pin_items(stepping_pg([0, 1, 2]), True, all_in) is None                       # not remapped
        assert coral.pin_items(stepping_pg([0, 1, 2], acting=[0, 1, coral.CRUSH_ITEM_NONE], state=remapped),
                               False, all_in) is None                                              # degraded
        assert coral.pin_items(stepping_pg([0, 1, 2], acting=[0, 1, 3], state="peering"), True, all_in) is None
        assert coral.pin_items(stepping_pg([0, 1, 2], acting=[1, 0, 2], state=remapped),
                               False, all_in) is None                                              # EC swap
        assert coral.pin_items(stepping_pg([0, 1, 3], acting=[0, 1, 2], upmaps=[(2, 3)], state=remapped),
                               True, lambda o: o != 2) is None                                     # acting OSD out
        assert coral.pin_items(stepping_pg([0, 2, 3], acting=[0, 1, 3], state=remapped), True, all_in,
                               bucket_of={0: "A", 1: "A", 2: "B", 3: "C"}.get) is None             # mon would cancel

    def test_pins_remapped_pgs_in_every_pool(self, logger):
        # the mgr's misplaced limit is cluster-wide: other pools' backfill holds the split back too
        cluster = MagicMock()
        cluster.mon_command.return_value = (0, b'', '')
        pgs = {"1.0": stepping_pg([3, 4, 5], acting=[0, 1, 2], state="active+remapped+backfilling"),
               "2.0": stepping_pg([3, 4, 5], acting=[1, 0, 2], state="active+remapped+backfill_wait"),
               "2.1": stepping_pg([3, 4, 5])}
        assert coral.pin_remapped_pgs(cluster, pgs, {2}, all_in, False, logger) == 2
        sent = {json.loads(c.args[0])["pgid"]: json.loads(c.args[0])["id"] for c in cluster.mon_command.call_args_list}
        assert sent == {"1.0": [3, 0, 4, 1, 5, 2], "2.0": [3, 1, 4, 0, 5, 2]}

    def test_holds_until_the_split_finishes(self, logger):
        dumps = [split_pool(1, pg_num=8, pg_num_target=16, pgp_num=8, pgp_num_target=16),
                 split_pool(1, pg_num=16, pg_num_target=16, pgp_num=12, pgp_num_target=16),
                 split_pool(1, pg_num=16, pg_num_target=16, pgp_num=16, pgp_num_target=16)]
        sent = []
        def mon_command(cmd_json, inbuf, timeout=5):
            cmd = json.loads(cmd_json)
            if cmd["prefix"] == "osd dump":
                pool = dumps[0] if len(sleeps) == 0 else dumps[min(len(sleeps), 2)]
                return 0, json.dumps({"pools": [pool], "pg_upmap_items": [],
                                      "osds": [{"osd": o, "up": 1, "in": 1} for o in range(6)]}).encode(), ""
            if cmd["prefix"] == "pg dump":
                return 0, json.dumps({"pg_map": {"pg_stats": [
                    {"pgid": "1.0", "up": [3, 4, 5], "acting": [0, 1, 2], "state": "active+remapped+backfilling",
                     "stat_sum": {"num_bytes": 1}}]}}).encode(), ""
            sent.append(cmd)
            return 0, b"", ""
        cluster = MagicMock()
        cluster.mon_command.side_effect = mon_command
        cluster.mgr_command.return_value = (0, b'{"active": false}', "")
        sleeps = []
        coral.hold_in_place(cluster, 30, logger, sleep=sleeps.append)
        assert sleeps == [coral.SPLIT_INTERVAL] * 2    # quicker than the balancing interval
        assert [c["pgid"] for c in sent] == ["1.0", "1.0"]

    def waiting_state(self):
        state = make_state({o: (0, 3) for o in range(8)}, {
            "1.0": ([3, 4, 5], []),             # waiting: data on 0, 1, 2
            "1.1": ([0, 6, 2], [(1, 6)]),       # waiting: data on 0, 1, 2, through an existing item
            "1.2": ([3, 4, 5], []),             # backfilling: leave it
            "1.3": ([3, 4, 5], []),             # degraded: can't pin
        })
        acting = {"1.0": [0, 1, 2], "1.1": [0, 1, 2], "1.2": [0, 1, 2], "1.3": [0, 1, coral.CRUSH_ITEM_NONE]}
        for pgid, pg in state["pgs"].items():
            pg["acting"] = acting[pgid]
            pg["state"] = ["active", "remapped", "backfilling" if pgid == "1.2" else "backfill_wait"]
        return state

    def test_pins_pgs_waiting_to_backfill(self, logger):
        cluster = MagicMock()
        cluster.mon_command.return_value = (0, b'', '')
        state = self.waiting_state()
        pins = coral.pin_waiting_pgs(cluster, state, False, logger)
        assert pins == {"1.0": [(3, 0), (4, 1), (5, 2)], "1.1": []}
        assert [json.loads(c.args[0])["pgid"] for c in cluster.mon_command.call_args_list] == ["1.0", "1.1"]
        # the state now shows the pins, for planning
        assert state["pgs"]["1.0"]["up"] == [0, 1, 2] and state["pgs"]["1.0"]["upmaps"] == pins["1.0"]
        assert state["pgs"]["1.1"]["up"] == [0, 1, 2] and state["pgs"]["1.1"]["upmaps"] == []
        assert state["pgs"]["1.2"]["up"] == [3, 4, 5]

    def test_dry_run_plans_as_if_pinned_and_sends_nothing(self, logger):
        cluster = MagicMock()
        state = self.waiting_state()
        assert set(coral.pin_waiting_pgs(cluster, state, True, logger)) == {"1.0", "1.1"}
        assert cluster.mon_command.call_count == 0
        assert state["pgs"]["1.0"]["up"] == [0, 1, 2]

    def test_run_shows_the_pins(self, logger, capsys):
        from types import SimpleNamespace
        args = SimpleNamespace(interval=60, preview_pgs=False)
        osd_dump = {**OSD_DUMP, "osds": [{"osd": 0, "up": 1, "in": 1, "weight": 1.0},
                                          {"osd": 1, "up": 1, "in": 1, "weight": 1.0}]}
        pg_dump = {"pg_map": {**PG_DUMP["pg_map"], "pg_stats": [
            {**PG_DUMP["pg_map"]["pg_stats"][0], "state": "active+remapped+backfill_wait"}]}}
        cluster = make_mock_cluster({"osd dump": osd_dump, "pg dump": pg_dump})
        cluster.mgr_command.return_value = (0, b'{"active": false}', "")
        coral.run_coral(cluster, args, False, True, logger)
        out = capsys.readouterr().out
        assert "1 PG(s) are waiting in backfill_wait" in out
        assert "ceph osd rm-pg-upmap-items 1.0" in out     # its only item sends it from 0 to 1
        # --preview leaves them alone
        coral.run_coral(cluster, args, True, True, logger)
        assert "backfill_wait" not in capsys.readouterr().out

    def test_announce_tells_the_user(self, capsys):
        coral.announce_splits({1: split_pool(1, pg_num=8, pg_num_target=16, pgp_num=8, pgp_num_target=16)})
        out = capsys.readouterr().out
        assert "pg_num 8/16, pgp_num 8/16" in out and "With --apply, coral speeds up the split" in out
        assert "pins each remapped PG, in any pool" in out
        coral.announce_splits({1: split_pool(1, pg_num=8, pg_num_target=16)}, is_dryrun=False)
        assert "Coral is speeding up the split" in capsys.readouterr().out

    def test_pg_states_from_the_brief_dump(self, logger):
        osd_dump = {"pg_upmap_items": [{"pgid": "1.0", "mappings": [{"from": 0, "to": 3}]}]}
        brief = [{"pgid": "1.0", "state": "active+remapped+backfilling", "up": [3, 1], "acting": [0, 1],
                  "up_primary": 3, "acting_primary": 0}]
        for reply in ({"pg_ready": True, "pg_stats": brief}, brief):    # newer and older releases
            cluster = MagicMock()
            cluster.mon_command.return_value = (0, json.dumps(reply).encode(), "")
            pgs = coral.get_pg_states(cluster, logger, osd_dump)
            assert pgs == {"1.0": {"up": [3, 1], "acting": [0, 1], "state": ["active", "remapped", "backfilling"],
                                   "acting_primary": 0, "num_bytes": 0, "upmaps": [(0, 3)]}}
            assert json.loads(cluster.mon_command.call_args.args[0])["dumpcontents"] == ["pgs_brief"]

    def test_pg_states_fall_back_to_the_full_dump(self, logger):
        cluster = make_mock_cluster()       # answers every 'pg dump' with the full dump
        pgs = coral.get_pg_states(cluster, logger, OSD_DUMP)
        assert pgs["1.0"]["up"] == [1] and pgs["1.0"]["upmaps"] == [(0, 1)]


class TestPreflight:
    def cluster(self, balancer=(0, b'{"active": false, "mode": "upmap"}', "")):
        cluster = MagicMock()
        cluster.mgr_command.return_value = balancer
        return cluster

    def test_clean_cluster(self):
        dump = {"flags": "sortbitwise,recovery_deletes", "require_min_compat_client": "luminous"}
        assert coral.preflight_checks(self.cluster(), dump) == ([], [])

    def test_balancer_on_is_an_error(self):
        errors, _ = coral.preflight_checks(self.cluster((0, b'{"active": true}', "")), {})
        assert errors == [coral.BALANCER_ON]

    def test_unknown_balancer_state_is_a_warning(self):
        for reply in ((-2, b"", "no mgr"), (0, b"not json", "")):
            errors, warnings = coral.preflight_checks(self.cluster(reply), {})
            assert errors == [] and "balancer" in warnings[0]

    def test_pre_luminous_clients_are_an_error(self):
        errors, _ = coral.preflight_checks(self.cluster(), {"require_min_compat_client": "jewel"})
        assert "luminous" in errors[0]
        assert coral.preflight_checks(self.cluster(), {"require_min_compat_client": "squid"}) == ([], [])

    def test_flags_that_block_data_movement_are_warnings(self):
        dump = {"flags": "noout,norebalance,sortbitwise", "flags_set": ["nobackfill", "norecover"]}
        errors, warnings = coral.preflight_checks(self.cluster(), dump)
        assert errors == []
        assert [w.split()[1] for w in warnings] == ["nobackfill", "norebalance", "norecover"]

    def test_apply_stops_before_changing_anything(self, logger, capsys):
        from types import SimpleNamespace
        args = SimpleNamespace(interval=60, preview_pgs=False)
        cluster = make_mock_cluster({"osd dump": {**OSD_DUMP, "osds": [
            {"osd": 0, "up": 1, "in": 1, "weight": 1.0}, {"osd": 1, "up": 1, "in": 1, "weight": 1.0}]}})
        cluster.mgr_command.return_value = (0, b'{"active": true}', "")
        with pytest.raises(coral.PreflightError):
            coral.run_coral(cluster, args, False, False, logger)
        prefixes = [json.loads(c.args[0])["prefix"] for c in cluster.mon_command.call_args_list]
        assert prefixes == ["osd dump"]
        assert "balancer" in capsys.readouterr().out
        # a dry run still shows the plan after the error
        coral.run_coral(cluster, args, False, True, logger)
        assert "PG(s) to change" in capsys.readouterr().out

    def test_failed_query_raises(self):
        cluster = MagicMock()
        cluster.mon_command.return_value = (-13, b"", "access denied")
        with pytest.raises(coral.CephCommandError, match="osd dump.*access denied"):
            coral.get_osd_dump(cluster)
        cluster.mon_command.return_value = (0, b"<html>", "")
        with pytest.raises(coral.CephCommandError, match="isn't JSON"):
            coral.get_osd_dump(cluster)


def watch_state(n_osds, moving=()):
    """n_osds OSDs of 10 GiB, OSD o holding o MiB more than the one before; OSDs in moving lose 2 GiB."""
    osds = {}
    for o in range(n_osds):
        cur = GiB + o * 2 ** 20
        fut = cur - 2 * GiB if o in moving else cur
        osds[o] = {"size": 10 * GiB, "in": 1, "up": 1, "device_class": "hdd", "crush_weight": 1.0,
                   "current_usage": cur, "future_usage": max(fut, 0), "current_pgs": 10, "future_pgs": 10}
    pgs = {"1.0": {"up": [0, 1], "acting": [0, 1], "state": ["active", "clean"]},
           "1.1": {"up": [2, 3], "acting": [2, 4], "state": ["active", "remapped", "backfilling"]}}
    return {"osds": osds, "pgs": pgs}


WATCH_DUMP = {"epoch": 7, "flags": "sortbitwise,noout", "pools": [], "osds": []}


class TestWatch:
    def test_small_cluster_gets_the_full_table(self):
        lines = coral.watch_frame(watch_state(4), WATCH_DUMP, {}, [], "12:00:00", 10, 200, 40)
        assert lines[0].startswith("coral --watch   12:00:00   epoch 7   every 10s") and "flags: noout" in lines[0]
        assert "PGs 2: 1 active+clean, 1 remapped, 1 backfilling" in lines[1]
        assert any("Current Usage" in line for line in lines)
        assert sum(1 for line in lines if line.startswith("│")) == 4 + 1      # header + 4 OSDs

    def test_large_cluster_fits_the_screen(self):
        state = watch_state(500, moving={7, 100})
        lines = coral.watch_frame(state, WATCH_DUMP, {}, [], "12:00:00", 10, 100, 30)
        assert len(lines) <= 30
        assert all(len(coral.ANSI.sub("", line)) <= 100 for line in lines)
        rule = next(i for i, line in enumerate(lines) if line.startswith("---"))
        shown = [int(line.split()[0]) for line in lines[rule + 1:-1]]
        # the fullest OSDs (the highest numbers), the two that change most, then more of the fullest
        assert shown[:7] == list(range(499, 492, -1)) and shown[7:9] == [100, 7]
        assert shown[9:] == list(range(492, 492 - len(shown) + 9, -1))
        assert lines[-1].startswith(f"{500 - len(shown)} more OSD(s) not shown")
        assert coral.clip(f"ab{coral.RED}cdef{coral.RESET}gh", 4) == f"ab{coral.RED}cd{coral.RESET}{coral.RESET}"

    def test_progress_and_eta(self):
        state = watch_state(4, moving={1})
        for osd in state["osds"].values():         # 4 GiB still to land somewhere
            osd["future_usage"] = osd["current_usage"] + GiB
        history = [(0, 6 * GiB), (60, 4 * GiB)]    # 2 GiB in a minute
        lines = coral.watch_frame(state, WATCH_DUMP, {"misplaced_ratio": 0.0123, "recovering_bytes_per_sec": GiB},
                                  history, "12:00:00", 10, 200, 40)
        moving = next(line for line in lines if line.startswith("Moving"))
        assert moving == ("Moving: 4.0 GiB still to land, 34.1 MiB/s, ETA 2m00s; 1.23% misplaced, "
                          "recovering 1.0 GiB/s")

    def test_source_refreshes_cheaply(self, logger):
        class Counting(FakeDomainCluster):
            def __init__(self):
                super().__init__()
                self.full = self.brief = 0
            def mon_command(self, cmd_json, inbuf, timeout=5):
                cmd = json.loads(cmd_json)
                if cmd["prefix"] == "pg dump":
                    if cmd.get("dumpcontents") == ["pgs_brief"]:
                        self.brief += 1
                    else:
                        self.full += 1
                if cmd["prefix"] == "pg stat":
                    return -22, b"", "no"
                return super().mon_command(cmd_json, inbuf, timeout)
        fake = Counting()
        now = [0]
        source = coral.WatchSource(fake, logger, clock=lambda: now[0])
        assert source.refresh()[2] and fake.full == 1
        now[0] = 60
        state, _, full = source.refresh()
        assert not full and fake.full == 1 and fake.brief == 1
        assert state["pgs"]["1.0"]["num_bytes"] == GiB       # sizes from the last full load
        fake.pg_num = 17                                    # a pool changed: reload
        fake.upmaps[16] = []
        fake.acting[16] = fake.up(16)
        assert source.refresh()[2] and fake.full == 2
        now[0] = 60 + coral.WATCH_FULL_REFRESH              # and every few minutes anyway
        assert source.refresh()[2] and fake.full == 3

    def test_loop(self, logger):
        import io
        from types import SimpleNamespace
        out = io.StringIO()
        fake = FakeDomainCluster()
        coral.run_watch(fake, SimpleNamespace(watch=5), logger, sleep=lambda s: None, out=out,
                        terminal_size=lambda: (120, 40), max_frames=2)
        text = out.getvalue()
        assert text.count("coral --watch") == 2 and "+-" in text and "\x1b[?1049h" not in text   # not a terminal
        with pytest.raises(coral.PreflightError, match="can't be combined with --apply"):
            coral.run_watch(fake, SimpleNamespace(watch=5, apply=True), logger)

    def test_interrupt_restores_the_terminal(self, logger):
        import io
        from types import SimpleNamespace
        class Tty(io.StringIO):
            def isatty(self):
                return True
        out = Tty()
        def interrupt(_):
            raise KeyboardInterrupt
        coral.run_watch(FakeDomainCluster(), SimpleNamespace(watch=5), logger, sleep=interrupt, out=out,
                        terminal_size=lambda: (120, 40))
        text = out.getvalue()
        assert text.startswith("\x1b[?1049h\x1b[?25l") and text.endswith("\x1b[?25h\x1b[?1049l")


class TestPrintUpmapPlan:
    def test_prints_first_round_and_summary(self, logger, capsys):
        state = make_state({0: (0, 0), 1: (1, 1), 2: (0, 1), 3: (1, 1)},
                           {"1.0": ([0, 1], [])})
        state["pgs"]["1.0"]["state"] = ["active", "clean"]
        state["pgs"]["1.0"]["original_up"] = [0, 1]
        state["pgs"]["1.0"]["original_upmaps"] = []
        coral.print_upmap_plan(state, {"1.0": [3, 2]}, 60, logger)
        out = capsys.readouterr().out
        assert "ceph osd pg-upmap-items 1.0 0 3" in out
        assert "1 PG(s) to change (2 shard move(s) in total)" in out

    def test_mentions_backfill_limits(self, logger, capsys):
        state = make_state({0: (0, 0), 1: (1, 1), 2: (0, 1), 3: (1, 1)}, {"1.0": ([0, 1], [])})
        state["pgs"]["1.0"]["state"] = ["active", "clean"]
        coral.print_upmap_plan(state, {"1.0": [3, 2]}, 60, logger, {o: 1 for o in range(4)})
        assert "Backfills per OSD (osd_max_backfills): 1 on 4 OSDs." in capsys.readouterr().out


class TestDisplayUsage:
    @staticmethod
    def _strip_ansi(s):
        import re
        return re.sub(r"\x1b\[[0-9;]*m", "", s)

    def _state(self, osds):
        # Helper that fills in just enough fields for display_usage
        return {"osds": {
            i: {
                "device_class": cfg.get("device_class", "hdd"),
                "crush_weight": cfg.get("crush_weight", 1.0),
                "size": cfg.get("size", 10 * GiB),
                "current_usage": cfg.get("current_usage", 0),
                "current_pgs": cfg.get("current_pgs", 0),
                "future_usage": cfg.get("future_usage", 0),
                "future_pgs": cfg.get("future_pgs", 0),
            }
            for i, cfg in osds.items()
        }}

    def test_empty_state_prints_nothing(self, capsys):
        coral.display_usage({"osds": {}})
        assert capsys.readouterr().out == ""

    def test_borders_align_across_rows(self, capsys):
        state = self._state({
            0:   {"current_pgs": 1, "future_pgs": 2},
            10:  {"current_pgs": 50, "future_pgs": 60},
            127: {"current_pgs": 1234, "future_pgs": 1240},
        })
        coral.display_usage(state)
        lines = [self._strip_ansi(l) for l in capsys.readouterr().out.splitlines()]
        # Every line should be the same visible length (table is rectangular)
        widths = {len(l) for l in lines}
        assert len(widths) == 1, f"line widths differ: {widths}\n" + "\n".join(lines)

    def test_zero_size_osd_does_not_divide_by_zero(self, capsys):
        state = self._state({0: {"size": 0, "current_usage": 0, "future_usage": 0}})
        coral.display_usage(state)  # must not raise
        assert "0.0%" in self._strip_ansi(capsys.readouterr().out)

    def test_includes_expected_column_headers(self, capsys):
        state = self._state({0: {}})
        coral.display_usage(state)
        out = self._strip_ansi(capsys.readouterr().out)
        for header in ("OSD", "Class", "Weight", "Size",
                       "Current Usage", "Future Usage", "Change"):
            assert header in out


class TestDisplayPgsByPool:
    @staticmethod
    def _strip_ansi(s):
        import re
        return re.sub(r"\x1b\[[0-9;]*m", "", s)

    def test_prints_label_per_osd(self, base_cluster_state, capsys):
        coral.display_pgs_by_pool(base_cluster_state)
        out = self._strip_ansi(capsys.readouterr().out)
        assert "osd.0" in out
        assert "osd.1" in out

    def test_marks_over_target_as_over(self, base_cluster_state, capsys):
        # OSD 1 default: future=1, ceil=1. Bump count above ceil → OVER.
        base_cluster_state["osds"][1]["future_pgs_by_pool"][1] = 5
        coral.display_pgs_by_pool(base_cluster_state)
        out = self._strip_ansi(capsys.readouterr().out)
        assert "OVER" in out

    def test_marks_under_target_as_under(self, base_cluster_state, capsys):
        # Raise OSD 0's floor so its count (0) lands under it
        base_cluster_state["osds"][0]["target_pgs_by_pool"][1] = (2, 3)
        coral.display_pgs_by_pool(base_cluster_state)
        out = self._strip_ansi(capsys.readouterr().out)
        assert "UNDER" in out

    def test_marks_on_target_as_ok(self, base_cluster_state, capsys):
        coral.display_pgs_by_pool(base_cluster_state)
        out = self._strip_ansi(capsys.readouterr().out)
        assert "OK" in out
        assert "OVER" not in out
        assert "UNDER" not in out

    def test_shows_floor_ceil_and_future_count(self, base_cluster_state, capsys):
        coral.display_pgs_by_pool(base_cluster_state)
        out = self._strip_ansi(capsys.readouterr().out)
        assert "Future PGs" in out
        assert "Floor" in out
        assert "Ceil" in out
        assert "rbd" in out

    def test_skips_osd_with_no_pool_entries(self, capsys):
        state = {
            "osds": {
                0: {"future_pgs_by_pool": {}, "target_pgs_by_pool": {}},
            },
            "pools": {},
        }
        coral.display_pgs_by_pool(state)
        out = self._strip_ansi(capsys.readouterr().out)
        assert "osd.0" not in out

    def test_borders_are_ascii_unless_stdout_is_a_terminal(self, capsys, monkeypatch):
        state = {"osds": {0: {"future_pgs_by_pool": {1: 0}, "target_pgs_by_pool": {1: (0, 1)}}},
                 "pools": {1: {"name": "rbd"}}}
        coral.display_pgs_by_pool(state)
        out = capsys.readouterr().out
        assert out.isascii() and "+-" in out and "|" in out
        monkeypatch.setattr(sys.stdout, "isatty", lambda: True)
        coral.display_pgs_by_pool(state)
        out = capsys.readouterr().out
        assert "┌─" in out and "│" in out

    def test_table_lines_have_uniform_width(self, capsys):
        # Mix of short and long pool names exercises dynamic width sizing.
        long_name = "default.rgw.buckets.index"
        state = {
            "osds": {
                0: {
                    "future_pgs_by_pool": {1: 0, 2: 0},
                    "target_pgs_by_pool": {1: (0, 1), 2: (0, 1)},
                },
                127: {
                    "future_pgs_by_pool": {1: 0, 2: 0},
                    "target_pgs_by_pool": {1: (0, 1), 2: (0, 1)},
                },
            },
            "pools": {1: {"name": "rbd"}, 2: {"name": long_name}},
        }
        coral.display_pgs_by_pool(state)
        out = self._strip_ansi(capsys.readouterr().out)
        # Every line that's part of a table (contains any box-drawing char)
        # should be the same visible length.
        box_chars = set("+|")    # ASCII borders: captured output isn't a terminal
        table_lines = [l for l in out.splitlines() if any(c in l for c in box_chars)]
        widths = {len(l) for l in table_lines}
        assert len(widths) == 1, f"table line widths differ: {widths}\n" + "\n".join(table_lines)
