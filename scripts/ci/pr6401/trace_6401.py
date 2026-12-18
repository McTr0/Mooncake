#!/usr/bin/env python3
"""Run the repository trace runner from the Mooncake root with per-master evidence."""

import argparse
import http.client
import importlib.util
import json
from pathlib import Path
import statistics
import sys


def kv_status(port, expected):
    conn = http.client.HTTPConnection("127.0.0.1", port, timeout=5)
    try:
        conn.request("GET", "/kv_events/status")
        resp = conn.getresponse()
        if resp.status != 200:
            raise RuntimeError(f"/kv_events/status returned HTTP {resp.status}")
        data = json.loads(resp.read())
        if data.get("enabled") is not expected:
            raise RuntimeError(f"Expected enabled={expected}, got {data}")
        return data
    finally:
        conn.close()


def read_peak_kib(pid):
    for line in Path(f"/proc/{pid}/status").read_text().splitlines():
        fields = line.split()
        if fields[:1] == ["VmHWM:"] and fields[-1] == "kB":
            peak = int(fields[1])
            if peak > 0:
                return peak
    raise RuntimeError(f"No positive VmHWM for the master process {pid}")


def attach(runner, enabled):
    orig_ready, orig_stop = runner.wait_for_master, runner.stop
    active = {}
    samples = {"base": [], "current": []}

    def ready(rpc_port, metrics_port, use_health, process, log_path, timeout):
        orig_ready(rpc_port, metrics_port, use_health, process, log_path, timeout)
        before = kv_status(metrics_port, enabled)
        active[process.pid] = (metrics_port, Path(log_path), before)

    def stop(process, ports, timeout):
        try:
            state = active.pop(process.pid, None)
            if state is not None and sys.exc_info()[0] is None:
                port, log_path, before = state
                side = log_path.name.split("-")[0]
                # Kernel high-water mark through workload completion, before
                # teardown. Read after the timed workload to avoid sampling it.
                peak = read_peak_kib(process.pid)
                after = kv_status(port, enabled)
                record = dict(
                    master_pid=process.pid,
                    side=side,
                    master_log=log_path.name,
                    peak_rss_KiB=peak,
                    kv_before=before,
                    kv_after=after,
                )
                log_path.with_suffix(".evidence.json").write_text(
                    json.dumps(record, indent=2) + "\n"
                )
                samples[side].append(peak)
        finally:
            orig_stop(process, ports, timeout)

    runner.wait_for_master = ready
    runner.stop = stop
    return samples


def main():
    parser = argparse.ArgumentParser(
        description="Run one RFC 6255 comparison on Linux. Use separate output folders."
    )
    parser.add_argument("--mode", choices=["on", "off"], required=True)
    parser.add_argument("--base-master", required=True)
    parser.add_argument("--current-master", required=True)
    parser.add_argument("--bench", required=True)
    parser.add_argument("--result-dir", type=Path, required=True)
    parser.add_argument("--runs", type=int, default=3)
    opt = parser.parse_args()
    if sys.platform != "linux":
        parser.error("Use Linux with /proc available for per-master peak RSS")
    if opt.runs < 3 or opt.runs % 2 != 1:
        parser.error("Use 3 or more pairs and an odd run count")
    runner_path = Path("mooncake-store/benchmarks/master_trace_runner.py").resolve()
    if not runner_path.is_file():
        parser.error("Run from the repository root")
    spec = importlib.util.spec_from_file_location("master_trace_runner", runner_path)
    runner = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(runner)
    enabled = opt.mode == "on"
    out = opt.result_dir.resolve()
    out.mkdir(parents=True, exist_ok=True)
    if any(out.iterdir()):
        parser.error(f"Choose an empty result directory to keep separate trials: {out}")
    samples = attach(runner, enabled)
    sys.argv = [
        str(runner_path),
        "--base-master",
        opt.base_master,
        "--current-master",
        opt.current_master,
        "--bench",
        opt.bench,
        "--result-dir",
        str(out),
        "--model",
        "fast25-toolagent",
        "--amplify",
        "2",
        "--speed",
        "0",
        "--runs",
        str(opt.runs),
        "--master-arg=--enable_kv_events=" + ("true" if enabled else "false"),
    ]
    if enabled:
        sys.argv += [
            "--master-arg=--kv_events_bind_endpoint=tcp://127.0.0.1:*",
            "--master-arg=--kv_events_backend_id=pr6401-trace",
        ]
    (out / "command.json").write_text(json.dumps(sys.argv, indent=2) + "\n")
    code = runner.main()
    if any(len(v) != opt.runs for v in samples.values()):
        raise RuntimeError(f"Missing RSS or publisher checks: {samples}")
    medians = {side: statistics.median(v) for side, v in samples.items()}
    summary = dict(
        enabled=enabled,
        runs_peak_KiB=samples,
        median_peak_KiB=medians,
        peak_median_change_pct=round(
            100 * (medians["current"] / medians["base"] - 1), 3
        ),
        spread_range_pct={
            s: round(100 * (max(v) - min(v)) / medians[s], 3)
            for s, v in samples.items()
        },
        trace_gate_exit=code,
    )
    (out / "rss.json").write_text(json.dumps(summary, indent=2) + "\n")
    print(json.dumps(summary, indent=2))
    return code


if __name__ == "__main__":
    sys.exit(main())
