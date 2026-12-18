"""Three interleaved writer trials per build with fresh, loopback-only etcd."""

import contextlib
import http.client
import json
import os
from pathlib import Path
import socket
from statistics import median
import subprocess
import sys
import tempfile
import time
import uuid


@contextlib.contextmanager
def isolated_etcd(out, name):
    with socket.socket() as client, socket.socket() as peer:
        client.bind(("127.0.0.1", 0))
        peer.bind(("127.0.0.1", 0))
        port = client.getsockname()[1]
        url = f"http://127.0.0.1:{port}"
        peer_url = f"http://127.0.0.1:{peer.getsockname()[1]}"
    with tempfile.TemporaryDirectory(dir=out.parent.parent) as db, (
        out / f"{name}.etcd.log"
    ).open("w") as log:
        env = {k: v for k, v in os.environ.items() if not k.startswith("ETCD_")}
        command = [
            "etcd",
            "--name=bench",
            f"--data-dir={db}",
            f"--listen-client-urls={url}",
            f"--advertise-client-urls={url}",
            f"--listen-peer-urls={peer_url}",
            f"--initial-advertise-peer-urls={peer_url}",
            f"--initial-cluster=bench={peer_url}",
            "--initial-cluster-state=new",
            "--initial-cluster-token=" + uuid.uuid4().hex,
        ]
        proc = subprocess.Popen(command, stdout=log, stderr=subprocess.STDOUT, env=env)
        try:
            end = time.monotonic() + 30
            while proc.poll() is None and time.monotonic() < end:
                conn = http.client.HTTPConnection("127.0.0.1", port, timeout=1)
                try:
                    conn.request("GET", "/health")
                    res = conn.getresponse()
                    if (
                        res.status == 200
                        and str(json.loads(res.read())["health"]).lower() == "true"
                    ):
                        break
                except (OSError, http.client.HTTPException):
                    pass
                finally:
                    conn.close()
                time.sleep(0.1)
            else:
                raise RuntimeError(f"Local etcd failed to start for {name}")
            if proc.poll() is not None:
                raise RuntimeError("etcd exited before the trial")
            yield f"127.0.0.1:{port}"
        finally:
            if proc.poll() is None:
                proc.terminate()
                try:
                    proc.wait(20)
                except subprocess.TimeoutExpired:
                    proc.kill()
                    proc.wait()


def summarize(trials):
    metrics = {}
    for key in (
        "entries_per_sec",
        "transactions_per_sec",
        "commit_to_callback_us",
        "cpu_cores_used",
    ):
        metrics[key] = {}
        for side, results in trials.items():
            values = [r[key] for r in results]
            mid = median(values)
            metrics[key][side] = dict(
                values=values,
                median=mid,
                spread_range_pct=100 * (max(values) - min(values)) / mid
                if mid
                else None,
            )
        a, b = (metrics[key][s]["median"] for s in ("base", "current"))
        metrics[key]["median_change_pct"] = 100 * (b / a - 1) if a else None
    return metrics


def main(work):
    out = work / "results" / "writer"
    out.mkdir()
    trials = {"base": [], "current": []}
    for i in range(3):
        order = ("base", "current") if i % 2 == 0 else ("current", "base")
        for side in order:
            name = f"{side}-{i}"
            result = out / f"{name}.json"
            with isolated_etcd(out, name) as endpoint, (out / f"{name}.log").open(
                "w"
            ) as log:
                args = [
                    str(
                        work
                        / f"{side}-build/mooncake-store/benchmarks/oplog_batch_bench"
                    ),
                    "--mode=writer",
                    "--endpoints=" + endpoint,
                    "--cluster_id=pr6401-" + uuid.uuid4().hex,
                    "--duration_sec=30",
                    "--warmup_sec=10",
                    f"--output_json={result}",
                ]
                print(*args, flush=True)
                subprocess.run(
                    args, check=True, timeout=300, stdout=log, stderr=subprocess.STDOUT
                )
            record = json.loads(result.read_text())
            if (
                record["mode"] != "writer"
                or record["failures"]
                or record["entries"] <= 0
                or record["batches"] <= 0
                or record["durable_sequence"] < record["entries"]
            ):
                raise RuntimeError(f"Incomplete writer trial {name}")
            trials[side].append(record)
    report = json.dumps(summarize(trials), indent=2)
    (out / "summary.json").write_text(report + "\n")
    print(report)


if __name__ == "__main__":
    main(Path(sys.argv[1]).resolve())
