---
name: bench-machines
description: Set up rented Ubuntu VMs for HamiltonDB benchmarks, run the benchmark suites on them in Rex tabs, pull results back to the laptop, and tear the machines down. Use when the user gives server/client IPs, asks to run benchmarks on the cloud machines, check a running benchmark, collect results, or is done with the machines.
---

# Benchmark machines

The user rents the VMs (Ubuntu, root SSH with their key) and deletes them in
the provider's console. Never create, stop or delete VMs, and never touch the
`aws` or `az` CLIs or anything Kubernetes. Everything else goes through
`benchmarks/cloud/machine.sh`, run on the laptop from the repo root.
`benchmarks/README.md` describes the suites and settings.

## Bring machines up

```sh
benchmarks/cloud/machine.sh up server=root@SERVER_IP client=root@CLIENT_IP [REF]
```

- Run it in the background. It takes about 10 minutes, mostly the release build. It
  bootstraps both machines in parallel: Rex (`rex server install`), Claude
  Code, the repo at `origin/REF` (default `main`), then `server.sh setup` /
  `client.sh setup`. On the server it formats and mounts a spare NVMe disk at
  `/mnt/hamilton` if there is one.
- REF must be pushed: the VMs clone from GitHub.
- When both finish, it sets `HOST` on the client in `/etc/environment` (private IP when reachable) and
  registers Rex hosts `hb-server` and `hb-client` (`ssh://root@IP`).
- Rerunning `up` for one role is safe, for example after a failure or to move to a new
  REF.
- Then tell the user to log in to Claude Code on the VMs themselves if they want it
  (`claude` in a tab there). If `hb-server` / `hb-client` don't show up in the
  app's Remote Hosts, they add them there with the same `ssh://root@IP`.

## Run a benchmark in Rex tabs

Long runs live in Rex windows on the VM's own Rex server, so they survive the
laptop sleeping. The commands below come from Rex's docs: check `rex -S hb-server --help`
and `rex -S hb-server window new --help` before the first use, and adjust.

```sh
rex -S hb-server new bench --json                    # once per machine; reuse if it exists (rex -S hb-server ls)
rex -S hb-server window new -s bench server --keep-open --json -- \
    bash -lc 'cd ~/hamilton_db/benchmarks && ./server.sh start && ./server.sh monitor'
rex -S hb-client new bench --json
rex -S hb-client window new -s bench client --keep-open --json -- \
    bash -lc 'cd ~/hamilton_db/benchmarks && ./client.sh check && ./client.sh all'
```

- For a quick smoke pass, prefix the client command with
  `RECORDS=1000000 THREADS="16 64" DURATION=30 WARMUP=10`. Ask before a full run:
  it takes about 1.5 hours.
- Check progress with `rex -S hb-client capture -s bench -b <block_id> --trim | tail -20`.
  Don't poll in a loop: check when the user asks or when a run should be done.
- When the client finishes, stop `monitor` with `rex -S hb-server send -s bench -b <block> $'\x03'`
  (Ctrl-C). If `send` won't send a control key, run `machine.sh ssh server pkill -INT -f 'perf stat'`.
- To profile at the plateau, run `./server.sh profile 30` in another window on `hb-server`.
- For a one-off command, `benchmarks/cloud/machine.sh ssh server|client CMD` is simpler
  than a tab.

## Results

```sh
benchmarks/cloud/machine.sh pull     # client results/ and server server-results/ into benchmarks/
python3 benchmarks/summarize.py benchmarks/results/<run> <server-results time>   # adds commits/sync
uv run benchmarks/plot.py benchmarks/results/<run> [other runs to overlay]
```

Show the user `summary.md` and the PNGs.

## Done for the day

`benchmarks/cloud/machine.sh down` pulls results, then forgets both machines (Rex hosts and
known_hosts). Then remind the user to delete the VMs in the provider console.
Billing continues until they do. `machine.sh ls` shows what's still registered.
