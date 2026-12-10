#!/usr/bin/env bash
# Capture what simulate.py needs from a Ceph cluster, as NAME.tar.gz.
#
#   ./capture.sh [-o DIR] [NAME]
#
# NAME defaults to ceph-YYYYMMDD. The archive holds NAME/ with:
#   osd_dump.json                 ceph osd dump
#   pg_dump.json                  ceph pg dump
#   osd_crush_rule_dump.json      ceph osd crush rule dump
#   osd_crush_tree_shadow.json    ceph osd crush tree --show-shadow
# Every command is read-only. Run it anywhere the ceph CLI works with admin
# (or mon/mgr read) access. Set CEPH to run ceph some other way, e.g.
#   CEPH="cephadm shell -- ceph" ./capture.sh
#   CEPH="ceph --cluster backup" ./capture.sh
# Then: ./simulate.py NAME.tar.gz

set -euo pipefail

usage() {
    sed -n '2,/^$/s/^# \{0,1\}//p' "$0" >&2
    exit "${1:-2}"
}

out_dir=.
while getopts "o:h" opt; do
    case $opt in
        o) out_dir=$OPTARG ;;
        h) usage 0 ;;
        *) usage ;;
    esac
done
shift $((OPTIND - 1))
[ $# -le 1 ] || usage
name=${1:-ceph-$(date +%Y%m%d)}
case $name in
    */* | "" | . | ..) echo "capture.sh: NAME can't be empty or contain '/'" >&2; exit 2 ;;
esac
read -r -a ceph <<< "${CEPH:-ceph}"

archive="$out_dir/$name.tar.gz"
if [ -e "$archive" ]; then
    echo "capture.sh: $archive already exists" >&2
    exit 1
fi

work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
mkdir "$work/$name"

capture() {     # FILE ARGS...: run ceph ARGS... --format json into FILE
    local file=$1
    shift
    echo "ceph $* > $file" >&2
    if ! "${ceph[@]}" "$@" --format json > "$work/$name/$file" 2> "$work/err"; then
        echo "capture.sh: 'ceph $*' failed:" >&2
        cat "$work/err" >&2
        exit 1
    fi
    # JSON starts with { or [ (ceph pg dump prints a blank line first)
    if ! awk 'NF { ok = ($1 ~ /^[[{]/); exit } END { exit !ok }' "$work/$name/$file"; then
        echo "capture.sh: 'ceph $*' didn't print JSON" >&2
        exit 1
    fi
}

capture osd_dump.json osd dump
capture pg_dump.json pg dump
capture osd_crush_rule_dump.json osd crush rule dump
capture osd_crush_tree_shadow.json osd crush tree --show-shadow

if ! grep -q '"pg_map"' "$work/$name/pg_dump.json"; then
    echo "capture.sh: warning: pg_dump.json has no pg_map (Ceph before Nautilus?); simulate.py won't read it" >&2
fi

tar -C "$work" -czf "$archive" "$name"
echo "Wrote $archive ($(du -h "$archive" | cut -f1))" >&2
