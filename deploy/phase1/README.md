# Phase 1 deployment

Phase 1 runs the harness against vLLM on GPU hardware under §10 of
[SPEC.md](../../SPEC.md), and every section number (§) below is
SPEC.md's. This directory holds the two-replica manifest `vllm.yaml` and
three scripts that capture state around a run; the last
section sets out the GPU host for the process-kill variant.

The configurations are `configs/phase1.yaml` (two replicas on
Kubernetes) and `configs/phase1-process-kill.yaml` (one standalone
container). `percentes-calibrate` measures single-replica capacity and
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

Each script writes one file to keep with the run's reports.

| Script | Runs on | When | Writes |
|---|---|---|---|
| `fingerprint.sh OUT [CONTAINER]` | the GPU host, over `ssh` from the client | once before and once after every run | the nvidia-smi clock and power state, CPU model and core count, kernel and memory; with CONTAINER, also the container's image id and digest, its start time and mounts, and the Docker server version |
| `gpusample.sh OUT [DURATION_SECONDS]` | the GPU host, over `ssh` from the client | from before the run until after it | one comma-separated row a second of performance state, clocks, temperature, power draw, utilization and active throttle reasons, for the duration or until killed |
| `serverlog.sh OUT docker CONTAINER [SINCE]` or `serverlog.sh OUT kube CONTEXT NAMESPACE POD [SINCE]` | wherever the Docker daemon or the named kubectl context is reachable | after the run | the server log with timestamps, from SINCE (a timestamp such as 2026-09-29T12:00:00Z) or from the start |

§6 asks for the fingerprint per replica per run, and §5 derives the
weight-load and CUDA-graph capture boundaries from the server log.
`gpusample.sh` records the GPU clock and throttle-reason counters that §10
asks to be reported beside G5, the gate that GPU clock and power
fingerprints are equal across replicas and runs. G5 does not read these
files and reports not applicable.

**Sampling over `ssh`.** The phases in the experiment profile
(`warmup_s`, `baseline_s`, `fault_window_timeout_s` and `cooldown_s`)
add up to 1020 s. Give `gpusample.sh` a duration longer than the run and
background the `ssh` on the client:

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

`percentes-campaign` runs on the client and needs this of the GPU host:

- its security rules admit port 22 (SSH) and port 8000 (the vLLM API)
  from the client's private address;
- it accepts the client's own key, which `--ssh-identity` names;
- `sudo` runs without a password: the remote scripts call Docker and the
  kill through `sudo -n`, which exits at once where sudo would prompt.

For this variant the campaign writes the server log and the fingerprints
itself, as `run-N-server.log`, `run-N-fingerprint-before.txt` and
`run-N-fingerprint-after.txt`, in place of `serverlog.sh` and
`fingerprint.sh`. The steps of a process-kill run are listed under
[Process kill](../../docs/ARCHITECTURE.md#process-kill) in
docs/ARCHITECTURE.md.
