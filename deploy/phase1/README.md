# Phase 1 deployment

Phase 1 runs the harness against vLLM on GPU hardware under §10 of
[SPEC.md](../../SPEC.md), and every section number (§) below is
SPEC.md's. This directory holds the two-replica manifest `vllm.yaml` and
three scripts that capture state around a run; the last
section sets out the GPU host for the process-kill variant.

The configurations are `configs/phase1.yaml` (two replicas on
Kubernetes) and `configs/phase1-process-kill.yaml` (one standalone
container). The calibration `configs/phase1.yaml` records was measured
against a standalone container; §10 requires a calibration on one
replica addressed directly by pod IP before any characterization run on
Kubernetes. `percentes-calibrate` measures single-replica capacity and
`percentes-campaign` repeats a run;
[docs/ARCHITECTURE.md](../../docs/ARCHITECTURE.md#binaries) describes both
commands and lists what is [not implemented](../../docs/ARCHITECTURE.md#not-implemented)
for real vLLM.

`vllm.yaml` is the §10 topology: two vLLM replicas with required
anti-affinity across two GPU worker nodes, no liveness probe and prefix
caching off. Each `PIN-AT-PHASE1` value is a placeholder for a value
measured at hardware bring-up and pinned under §6. The manifest is not
deployable until every placeholder is replaced.

## Capture scripts

Each script writes one file, OUT, to keep with the run's reports;
arguments in brackets are optional.

| Script | Runs on | When | Writes |
|---|---|---|---|
| `fingerprint.sh OUT [CONTAINER]` | the GPU host, over `ssh` from the client | once before and once after every run | the nvidia-smi clock and power state, CPU model and core count, kernel and memory; with CONTAINER, also the container's image id and digest, its start time and mounts, and the Docker server version |
| `gpusample.sh OUT [DURATION_SECONDS]` | the GPU host, over `ssh` from the client | from before the run until after it | a header line and one comma-separated row per GPU of performance state, clocks, temperature, power draw, utilization and active throttle reasons, then the same rows once a second for the duration or until killed |
| `serverlog.sh OUT docker CONTAINER [SINCE]` or `serverlog.sh OUT kube CONTEXT NAMESPACE POD [SINCE]` | wherever the Docker daemon or the named kubectl context is reachable | after the run | the server log with timestamps, from SINCE (a timestamp such as 2026-09-29T12:00:00Z) or from the start |

§6 asks for the fingerprint per replica per run, and §5 reads the
weight-load and CUDA-graph capture times from the server log.
`gpusample.sh` records the GPU clocks and the throttle reasons active at
each sample; §10 asks for clock and throttle-reason counters to be
reported beside G5, the gate that GPU clock and power fingerprints are
equal across replicas and runs. G5 does not read these files and reports
not applicable.

**Sampling over `ssh`.** The phases in the experiment profile
(`warmup_s`, `baseline_s`, `fault_window_timeout_s` and `cooldown_s`)
add up to 1020 s. Give `gpusample.sh` a duration longer than the run and
background the `ssh` on the client, replacing `GPU_HOST` with the GPU
host's name or address:

```
ssh ubuntu@GPU_HOST percentes/deploy/phase1/gpusample.sh gpu-samples.csv 1100 &
```

**Sampling in a shell on the host.** Start it before the run as a plain
background command and kill it after:

```
deploy/phase1/gpusample.sh gpu-samples.csv &
SAMPLER=$!
# the run
kill "$SAMPLER"
```

## Process kill

The process-kill variant (§1) runs one vLLM container under Docker on the
GPU host. The container is started with `--restart on-failure`, the
restart policy §6 pins. After a SIGKILL (signal 9, which a process cannot
catch) sent from the host to the container's process 1, that policy
starts the same container again in place.

`percentes-campaign` runs on the client with
`--config configs/phase1-process-kill.yaml`. It needs `--container`, the
container name that `pins.container.name` records, and `--probe-direct`,
the replica's base URL, which its readiness checks poll. The load and
the metrics sampling go to the configuration's `target.base_url` and
`target.metrics_urls`, the addresses of the 16 September 2026
calibration; `--target` and `--metrics` replace them on the run day, and
`campaign.json` records each replacement without its user name and
password, query or fragment. With `--ssh-target ubuntu@GPU_HOST`, where
`GPU_HOST` is the GPU host's name or address, it runs its Docker
commands and the kill on that host over `ssh`, and without it on the
client itself. A remote run needs this of the GPU host:

- its security rules admit port 22 (SSH) and the port of the replica's
  base URL (8000 in the supplied configuration) from the client's
  private address;
- it accepts the client's key, which `ssh` must be able to use with no
  passphrase prompt, since the campaign runs `ssh` with `BatchMode=yes`;
  `--ssh-identity` names the key file where `ssh` would not otherwise try
  it;
- `sudo` runs without a password: the remote scripts call Docker and the
  kill through `sudo -n`, which exits at once where sudo would prompt.

For this variant the campaign writes the server log and the fingerprints
itself, as `run-N-server.log`, `run-N-fingerprint-before.txt` and
`run-N-fingerprint-after.txt` for run N, counted from 1, in place of
`serverlog.sh` and `fingerprint.sh`. The steps of a process-kill run are
listed under [Process kill](../../docs/ARCHITECTURE.md#process-kill) in
docs/ARCHITECTURE.md.
