# OLTP benchmarks on two machines

One machine runs `hamilton-server`, the other drives load over the network.
Point reads and single-row writes use [go-ycsb](https://github.com/pingcap/go-ycsb).
Conflicting multi-statement transactions use `pgbench` with `transfer.sql`,
because every go-ycsb operation is a single autocommit statement.

| Suite | Mix | Tool |
|---|---|---|
| `insert_only` | 100% insert | go-ycsb (the initial `load` is also an insert run) |
| `update_only` | 100% update | go-ycsb |
| `write_heavy` | 80% update, 20% point read | go-ycsb |
| `read_heavy` | 80% point read, 20% update | go-ycsb |
| `read_only` | 100% point read, the read ceiling | go-ycsb |
| `conflict` | `BEGIN; UPDATE a; UPDATE b; COMMIT` over the first `hot` accounts | pgbench, retries on `40001` |

Keys follow YCSB's zipfian distribution, rows are 10 × 100-byte fields, and
every operation is its own transaction. Each go-ycsb suite runs at every
thread count in `THREADS` for `DURATION` seconds, after one warmup run. The
conflict suite runs once per `hot` size. After each conflict run it checks
that `sum(balance)` is still 0.

## Machines

To skip the manual setup below on fresh Ubuntu VMs, run
`cloud/machine.sh up server=root@IP client=root@IP` from your laptop. It
bootstraps both machines over SSH and registers them as Rex hosts.
`cloud/machine.sh down` pulls the results and forgets the machines. Claude Code
drives the whole flow through the `bench-machines` skill.


- **Same AZ and a cluster placement group.** Connect over private IPs. Open
  TCP 6942 in the server's security group to the client's security group only.
- **Ubuntu 24.04** on both. Its `postgresql-client` ships pgbench 16, which
  has the `--max-tries` flag the conflict suite needs.
- **Server:** 32 vCPUs is 16 physical cores with hyperthreading. The disk
  decides write latency more than anything else. On EBS gp3 every fdatasync
  takes ~0.5–1 ms; on local NVMe it takes tens of µs. An instance-store type
  (`m6id.8xlarge`, `c6id.8xlarge`, `m7gd.8xlarge`) measures the engine. EBS
  measures the engine plus the network disk. `server.sh disk` records which
  one you got.
- **Client:** 16 vCPUs (`c7i.4xlarge`) is enough for 256 go-ycsb threads.
  Watch `top` on the client during a run: if the client is the busier
  machine, the numbers measure the client, not the server.

## Server

```bash
git clone <repo> hamilton_db && cd hamilton_db/benchmarks   # the commit you want to measure
./server.sh setup                    # apt packages, rustup, samply, release build

# Instance-store NVMe (skip on EBS; then use any directory as DATA_DIR):
lsblk                                # find the instance disk, e.g. nvme1n1
sudo mkfs.ext4 -F /dev/nvme1n1
sudo mkdir -p /mnt/hamilton && sudo mount -o noatime /dev/nvme1n1 /mnt/hamilton
sudo chown "$USER" /mnt/hamilton

./server.sh disk                     # 60 s fdatasync latency test
./server.sh start                    # fresh database, listening on 0.0.0.0:6942
./server.sh monitor                  # second terminal (tmux); Ctrl-C after the client finishes
```

`start` sizes the buffer pool to a quarter of RAM; override it with
`POOL_SIZE=<4 KiB frames>`. `start` always deletes the previous database.
`monitor` writes per-second fdatasync counts, iostat, mpstat and pidstat to
`server-results/<start time>/`. `summarize.py` uses the fdatasync counts to
report **commits per sync**, the group-commit batch size.

To profile while a run is at its plateau: `./server.sh profile 30`, then
`samply load` the file on your laptop.

## Client

Only the `benchmarks/` folder is needed:

```bash
scp -r benchmarks client:          # from your laptop, or git clone
cd benchmarks
./client.sh setup                    # go, go-ycsb, psql, pgbench
export HOST=10.0.1.23                # the server's private IP
./client.sh check
```

Do a short pass first to catch problems (about 20 minutes):

```bash
RECORDS=1000000 THREADS="16 64" DURATION=30 WARMUP=10 ./client.sh all
```

Then the full run, in tmux. It takes about 1.5 hours with the defaults: a
10M-row load, then 6 thread counts × 5 suites × 120 s, then 5 conflict levels.

```bash
./server.sh start                    # on the server: fresh database
./client.sh all                      # on the client
```

Results go to `results/<time>-<LABEL>/`:
- one raw output file per run
- `manifest.tsv`, with the start and end time of each run
- `summary.md` and `summary.csv`
- `throughput.png`, `latency.png` and `conflict.png`, when `uv` is installed.
  To overlay several runs, such as Hamilton and Postgres, on one set of graphs:
  `uv run plot.py results/<hamilton run> results/<postgres run>`

To add commits per sync, copy the server's results folder over and summarize
again:

```bash
scp -r server:hamilton_db/benchmarks/server-results/<time> .
python3 summarize.py results/<run> <time>
```

Settings are environment variables, with defaults at the top of `client.sh`:
`RECORDS`, `LOAD_THREADS`, `THREADS`, `DURATION`, `WARMUP`, `SUITES`,
`ACCOUNTS`, `HOT`, `CONFLICT_CLIENTS`, `MAX_TRIES` and `LABEL`. To rerun one
suite against the loaded data, use `./client.sh run update_only conflict`.

## A Postgres baseline

Numbers mean more beside Postgres on the same server, disk and client. Install
`postgresql-16` on the server and put its data directory on the same disk. Set:
- `listen_addresses = '*'` and a `pg_hba.conf` line for the client's subnet
- `shared_buffers` to a quarter of RAM
- `max_connections = 300`

Leave `fsync` and `synchronous_commit` at their defaults so durability matches.
Then:

```bash
createdb ycsb
LABEL=postgres PORT=5432 PGUSER=bench PGPASSWORD=... ./client.sh all
```

At Postgres's default `READ COMMITTED`, conflicting transfers wait on row locks
instead of failing. Set `default_transaction_isolation = 'serializable'` to
compare conflict handling with Hamilton's like for like.

## Reading the results

- **Throughput by threads** should rise, then flatten. Where it flattens and
  why is the finding: check CPU in `mpstat.txt`, disk in `iostat.txt`, and a
  profile.
- **Commits/sync** near 1 under many threads means every commit pays for its
  own fdatasync. Much larger means group commit is batching. The count
  includes checkpoint syncs of the data file, so it's a lower bound.
- **`*_ERROR` counts** in the go-ycsb tables are operations that failed.
  Usually that's a `40001` on a hot key: go-ycsb doesn't retry, so they
  count against throughput.
- **Conflict table:** commits/s against `hot` shows how throughput holds up as
  contention grows. `retries per commit` is the work thrown away. Any
  `sum(balance)` other than 0 is a correctness bug, not a performance number.
