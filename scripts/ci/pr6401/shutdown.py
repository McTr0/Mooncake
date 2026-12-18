"""Run every shutdown case against a fresh etcd and reject missing or skipped cases."""

import os
from pathlib import Path
import re
import subprocess

from writer import isolated_etcd


def main():
    cases = """
        ServingLeaderSigtermDrainsAndReleasesLease StandbySigtermLeavesLeaderUntouched
        WarmupSigtermReleasesLease OplogLeaderCommitsQueuedRecordsBeforeExit
        SigtermRacingLeaseLossExitsZeroRevokeFirst SigtermRacingLeaseLossExitsZeroSignalFirst
        SigtermBeforeServeStartStopsWriter SigtermBeforeServeActivationNeverServes
        InjectedPredicateDrivesServingShutdown SecondSigtermDuringDrainExits143
        SigtermWaitsForAdmittedHandler SigtermStopsPrunerBeforeRpcDrainAndJoinsBeforeLeaseRelease
        InjectedRequestBlockedInDrainEndsByWatchdog LateRequestAfterOrdinaryReleaseKeepsResult
        SigtermReleasesAfterAdminDrain FailedShutdownReleaseExitsNonzero
        FailedOrdinaryReleaseThenRequestExitsNonzero SigtermFailoverSkipsLeaseTtl
    """.split()
    wanted = {"HighAvailabilityTest." + name for name in cases}
    out = Path("results/shutdown").resolve()
    out.mkdir()
    log = out / "shutdown.log"
    binary = Path("current-build/mooncake-store/tests/high_availability_test").resolve()
    env = dict(os.environ, GTEST_FILTER=":".join(sorted(wanted)))
    with isolated_etcd(out, "ha") as endpoint, log.open("w") as stream:
        run = subprocess.run(
            [str(binary), "--etcd_endpoints=" + endpoint],
            env=env,
            cwd=binary.parent,
            stdout=stream,
            stderr=subprocess.STDOUT,
            timeout=1800,
        )
    text = log.read_text(errors="replace")
    passed = set(re.findall(r"\[\s+OK \]\s+(\S+)", text))
    print(f"HA shutdown cases passed: {len(passed)}/{len(wanted)}")
    if run.returncode or passed != wanted:
        print(text[-6000:])
        raise SystemExit(f"Missing successful HA results: {sorted(wanted - passed)}")


if __name__ == "__main__":
    main()
