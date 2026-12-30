#!/usr/bin/env python3
"""Detached 100K sealed 9-byte-object ObjectInfo benchmark.

The extent size and DN small-append threshold are set from one
--extent-bytes value. --per-stream controls the SN stream extent limit. The
common-object seal limit remains at its configured value because a common
object can span many extents.
"""

from __future__ import annotations

import argparse
import pathlib
import re
import shutil
import subprocess
import sys
import tempfile
import time
import tomllib
import traceback


OBJECTS = 100_000
PER_STREAM = 1 << 20


def set_number(text: str, key: str, value: int, *, insert_after: str | None = None) -> str:
    pattern = re.compile(rf"(?m)^{re.escape(key)}\s*=\s*\d+\s*$")
    matches = list(pattern.finditer(text))
    line = f"{key} = {value}"
    if len(matches) == 1:
        return pattern.sub(line, text, count=1)
    if matches:
        raise RuntimeError(f"expected at most one {key} setting")
    if insert_after is None or text.count(insert_after) != 1:
        raise RuntimeError(f"cannot add the {key} setting")
    return text.replace(insert_after, insert_after + line + "\n", 1)


def worker(
    extent_bytes: int,
    per_stream: int,
    create_clients: int,
    create_depth: int,
    output: pathlib.Path,
) -> int:
    root = pathlib.Path(__file__).resolve().parent.parent
    laws = root / "target/release/laws"

    def run(args: list[object]) -> None:
        command = [str(arg) for arg in args]
        print("+ " + " ".join(command), flush=True)
        subprocess.run(command, cwd=root, check=True)

    def wait_for_leaders(cluster: pathlib.Path, run_dir: pathlib.Path) -> None:
        services = subprocess.check_output(
            [str(laws), "--config", str(cluster), "services"], cwd=root, text=True
        )
        members = [
            row.split()[0]
            for row in services.splitlines()
            if len(row.split()) >= 2 and row.split()[1] in {"ks", "sn", "dn"}
        ]
        deadline = time.monotonic() + 60
        while True:
            missing = []
            for identity in members:
                process_config = tomllib.loads(
                    (run_dir / identity / "process.toml").read_text()
                )
                result = subprocess.run(
                    [
                        str(laws),
                        "--config",
                        str(cluster),
                        "--at",
                        process_config["listen"],
                        "--to",
                        identity,
                        "status",
                    ],
                    cwd=root,
                    stdout=subprocess.PIPE,
                    stderr=subprocess.STDOUT,
                    text=True,
                )
                if not re.search(r"\braft_leader\s+\d+\b", result.stdout) or (
                    "raft_failed false" not in result.stdout
                ):
                    missing.append(identity)
            if not missing:
                print(
                    "benchmark: every KS, SN, and DN member has a healthy known leader",
                    flush=True,
                )
                return
            if time.monotonic() >= deadline:
                raise RuntimeError("no healthy known Raft leader on: " + ", ".join(missing))
            time.sleep(0.02)

    def wait_for_stages(run_dir: pathlib.Path) -> None:
        print("benchmark: waiting for each SN's first staging area", flush=True)
        deadline = time.monotonic() + 180
        sn_dirs = sorted(path for path in run_dir.glob("SN*") if path.is_dir())
        while True:
            missing = []
            for sn_dir in sn_dirs:
                result = subprocess.run(
                    [
                        str(laws),
                        "log-grep",
                        "--path",
                        str(sn_dir / "logs"),
                        "--log-name",
                        sn_dir.name.lower(),
                        "SN staging area ready",
                        "--limit",
                        "1",
                    ],
                    cwd=root,
                    stdout=subprocess.PIPE,
                    stderr=subprocess.DEVNULL,
                    text=True,
                )
                if "SN staging area ready" not in result.stdout:
                    missing.append(sn_dir.name)
            if not missing:
                print("benchmark: first ready staging area logged on all SNs", flush=True)
                return
            if time.monotonic() >= deadline:
                raise RuntimeError("timed out waiting for first staging area on: " + ", ".join(missing))
            time.sleep(0.2)

    config_dir = output / "config"
    config_dir.mkdir(exist_ok=True)
    for source in (root / "config").glob("*.toml"):
        shutil.copy2(source, config_dir / source.name)

    cluster_path = config_dir / "cluster.toml"
    cluster_text = cluster_path.read_text()
    cluster_text = set_number(cluster_text, "seal_bytes", extent_bytes)
    cluster_text = set_number(cluster_text, "per_stream", per_stream)
    cluster_path.write_text(cluster_text)

    dn_path = config_dir / "dn.toml"
    dn_text = dn_path.read_text()
    self_hosted = "self_hosted = true\n"
    dn_text = set_number(
        dn_text,
        "common_object_small_append_bytes",
        extent_bytes,
        insert_after=self_hosted,
    )
    dn_path.write_text(dn_text)

    run_dir = output / "run"
    cluster = run_dir / "cluster-effective.toml"
    prefix = f"/bench/sealed-small-{extent_bytes}-{output.name}/"
    result = 0
    try:
        print(
            f"=== {OBJECTS:,} sealed 9-byte objects; extent seal and DN packing limits {extent_bytes} bytes; DN common-object seal limit remains configured; create={create_clients}x{create_depth}; per_stream={per_stream} ===",
            flush=True,
        )
        run(
            [
                root / "scripts/start-laws",
                "--release",
                "--run-dir",
                run_dir,
                "--config",
                config_dir,
            ]
        )
        wait_for_leaders(cluster, run_dir)
        wait_for_stages(run_dir)

        client = [laws, "--config", cluster, "--to", "FE0"]
        run(
            client
            + [
                "bench-create",
                "--objects",
                OBJECTS,
                "--batch",
                1,
                "--append-and-seal",
                "--payload-bytes",
                9,
                "--clients",
                create_clients,
                "--depth",
                create_depth,
                "--trials",
                1,
                "--prefix",
                prefix,
            ]
        )
        run(
            client
            + [
                "bench-info",
                "--objects",
                OBJECTS,
                "--batch",
                1,
                "--clients",
                16,
                "--depth",
                128,
                "--seconds",
                5,
                "--trials",
                3,
                "--trial",
                1,
                "--flags",
                23,
                "--prefix",
                prefix,
            ]
        )
        run(
            client
            + [
                "bench-info",
                "--objects",
                OBJECTS,
                "--batch",
                1000,
                "--clients",
                16,
                "--depth",
                16,
                "--seconds",
                5,
                "--trials",
                3,
                "--trial",
                1,
                "--flags",
                23,
                "--prefix",
                prefix,
            ]
        )
    except Exception:
        result = 1
        try:
            traceback.print_exc()
        except OSError:
            pass
    finally:
        try:
            with (output / "stop.log").open("w") as stop_log:
                subprocess.run(
                    [str(root / "scripts/stop-laws"), "--run-dir", str(run_dir)],
                    cwd=root,
                    stdout=stop_log,
                    stderr=subprocess.STDOUT,
                    check=False,
                )
        except OSError:
            result = 1
        try:
            (output / "status").write_text(str(result) + "\n")
        except OSError:
            pass
    return result


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--extent-bytes", type=int, required=True)
    parser.add_argument("--per-stream", type=int, default=PER_STREAM)
    parser.add_argument("--create-clients", type=int, default=16)
    parser.add_argument("--create-depth", type=int, default=16)
    parser.add_argument("--output-root", type=pathlib.Path, default=pathlib.Path("/tmp"))
    parser.add_argument("--worker", action="store_true", help=argparse.SUPPRESS)
    parser.add_argument("--output", type=pathlib.Path, help=argparse.SUPPRESS)
    args = parser.parse_args()
    if args.extent_bytes < 9 or args.extent_bytes > 0xFFFF_FFFF:
        parser.error("--extent-bytes must be between 9 and 2^32-1")
    if args.per_stream < 1:
        parser.error("--per-stream must be positive")
    if args.create_clients < 1 or args.create_depth < 1:
        parser.error("--create-clients and --create-depth must be positive")

    if args.worker:
        if args.output is None:
            parser.error("worker mode requires --output")
        return worker(
            args.extent_bytes,
            args.per_stream,
            args.create_clients,
            args.create_depth,
            args.output,
        )

    args.output_root.mkdir(parents=True, exist_ok=True)
    output = pathlib.Path(
        tempfile.mkdtemp(
            prefix=f"delawson-sealed-small-info-{args.extent_bytes}-",
            dir=args.output_root,
        )
    )
    log = (output / "output.log").open("w")
    child = subprocess.Popen(
        [
            sys.executable,
            str(pathlib.Path(__file__).resolve()),
            "--extent-bytes",
            str(args.extent_bytes),
            "--per-stream",
            str(args.per_stream),
            "--create-clients",
            str(args.create_clients),
            "--create-depth",
            str(args.create_depth),
            "--worker",
            "--output",
            str(output),
        ],
        cwd=pathlib.Path(__file__).resolve().parent.parent,
        stdin=subprocess.DEVNULL,
        stdout=log,
        stderr=subprocess.STDOUT,
        start_new_session=True,
    )
    log.close()
    (output / "pid").write_text(str(child.pid) + "\n")
    print(f"PID {child.pid}; results in {output}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
