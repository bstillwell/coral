import json
import os
import subprocess

import pytest

import simulate
from test_simulate import synthetic_capture

SCRIPT = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "capture.sh")
COMMANDS = {
    "osd dump --format json": "osd_dump",
    "pg dump --format json": "pg_dump",
    "osd crush rule dump --format json": "crush_rule_dump",
    "osd crush tree --show-shadow --format json": "crush_tree",
}


@pytest.fixture
def fake_ceph(tmp_path):
    """A stand-in for the ceph CLI answering capture.sh's commands from synthetic_capture()."""
    capture = synthetic_capture()
    data = tmp_path / "data"
    data.mkdir()
    cases = []
    for args, key in COMMANDS.items():
        (data / f"{key}.json").write_text(json.dumps(capture[key]))
        # ceph pg dump prints "dumped all" on stderr and a blank line before its JSON
        extra = 'echo "dumped all" >&2; echo; ' if key == "pg_dump" else ""
        cases.append(f'    "{args}") {extra}cat "{data}/{key}.json" ;;')
    stub = tmp_path / "ceph"
    stub.write_text("#!/usr/bin/env bash\n"
                    'case "$*" in\n' + "\n".join(cases) + "\n"
                    '    *) echo "unexpected: $*" >&2; exit 22 ;;\nesac\n')
    stub.chmod(0o755)
    return capture, stub


def run(stub, *args, cwd):
    return subprocess.run(["bash", SCRIPT, *args], cwd=cwd, env={**os.environ, "CEPH": str(stub)},
                          capture_output=True, text=True)


def test_writes_a_capture_simulate_can_load(fake_ceph, tmp_path):
    capture, stub = fake_ceph
    out = tmp_path / "out"
    out.mkdir()
    result = run(stub, "-o", str(out), "lab", cwd=tmp_path)
    assert result.returncode == 0, result.stderr
    assert simulate.load_capture(str(out / "lab.tar.gz")) == capture


def test_refuses_to_overwrite(fake_ceph, tmp_path):
    _, stub = fake_ceph
    (tmp_path / "lab.tar.gz").write_text("keep me")
    result = run(stub, "lab", cwd=tmp_path)
    assert result.returncode == 1 and "already exists" in result.stderr
    assert (tmp_path / "lab.tar.gz").read_text() == "keep me"


def test_refuses_output_that_isnt_json(fake_ceph, tmp_path):
    _, stub = fake_ceph
    stub.write_text("#!/usr/bin/env bash\necho\necho 'no valid command found'\n")
    result = run(stub, "lab", cwd=tmp_path)
    assert result.returncode == 1 and "didn't print JSON" in result.stderr
    assert not (tmp_path / "lab.tar.gz").exists()


def test_a_failing_command_leaves_no_archive(fake_ceph, tmp_path):
    _, stub = fake_ceph
    stub.write_text("#!/usr/bin/env bash\necho 'Error EACCES: access denied' >&2\nexit 13\n")
    result = run(stub, "lab", cwd=tmp_path)
    assert result.returncode == 1
    assert "'ceph osd dump' failed" in result.stderr and "EACCES" in result.stderr
    assert not (tmp_path / "lab.tar.gz").exists()
