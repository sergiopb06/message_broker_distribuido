# Distributed message broker

A Kafka-like message broker written in C with Pthreads and MPI. Each MPI process is a broker; clients connect to the brokers over TCP.

- `brokerd`: the broker. Broker `r` listens on port `base + r` and keeps its data in `<data>/broker<r>/`.
- `mbcli`: command-line client.
- `mbbench`: load generator used for the metrics.

## Build

Install the dependencies (gcc, make and an MPI with `MPI_THREAD_MULTIPLE` support; Open MPI or MPICH):

- `sudo apt install build-essential openmpi-bin libopenmpi-dev`

Build the project:

- Run `make`
- The executables are created in `bin/`: `brokerd`, `mbcli`, `mbbench` and the test programs.
- `make clean` removes `build/` and `bin/`.
- The `Makefile` uses `-std=c23`; if the compiler does not support it, it falls back to `c2x` or `c11`.

## Run on one machine

- Run `mpirun -np 3 ./bin/brokerd --base-port 9000 --data ./data`
- Args:
    - `-np` is the number of brokers (MPI processes).
    - `--base-port` is the port of broker 0 (9000 by default). Broker `r` uses `base + r`.
    - `--data` is the data directory (`./data` by default).
- If the machine has fewer cores than brokers, add `--oversubscribe` to `mpirun`.
- With Open MPI, run `export OMPI_MCA_mpi_yield_when_idle=1` first, so the MPI receiver thread does not use a full core when several brokers share the machine.
- Optional: the `MB_REPLICA_TIMEOUT_MS` variable (3000 by default) is the time without a fetch after which a replica leaves the ISR. With Open MPI, pass it to every broker with `mpirun -x MB_REPLICA_TIMEOUT_MS`.
- Stop it with Ctrl-C or with the client's `shutdown` command.

## Run on several machines

One broker per machine. Every machine needs the project built at the same path (or a shared directory), the same MPI, and passwordless SSH between them.

- Create a `hosts` file with one machine per line:

```
node1 slots=1
node2 slots=1
node3 slots=1
```

- Run from the first machine:
    - Open MPI: `mpirun -np 3 --hostfile hosts --map-by node ./bin/brokerd --base-port 9000 --data /tmp/mb`
    - MPICH: `mpiexec -n 3 -f hosts -ppn 1 ./bin/brokerd --base-port 9000 --data /tmp/mb`
- Each broker stores its data on the local disk of its machine, in `/tmp/mb/broker<r>/`.
- Clients connect to the IP of the broker's machine and to port `base + r`.
- For the Kabré cluster (CeNAT, with Slurm) there are scripts that build, test and measure: see `scripts/kabre/README.md`.

## Run the client

- Run `./bin/mbcli <host:port> <command>`
- The first argument is the address of any broker, for example `127.0.0.1:9000`. `host port` is also accepted. A `produce` can reach any broker: if it is not the leader of the partition, it forwards the request to the leader.
- Commands:
    - `topic create <topic> -p <partitions> -r <replication> [--retention-bytes <bytes>]`: creates a topic.
    - `topic list`: lists the topics.
    - `topic describe <topic>`: leader, replicas, ISR, HWM and LEO of each partition.
    - `produce <topic> [-k <key>] [--acks 0|1|all]`: reads standard input and sends each line as a message. Messages with the same key go to the same partition; without a key they are spread round-robin. `--acks all` by default.
    - `consume <topic> -g <group> [--from-beginning]`: reads as a member of a group and keeps waiting for new messages until Ctrl-C. If the group already has a committed offset, it continues from there; otherwise, with `--from-beginning` it starts at the first message, and without it it only reads what arrives after joining.
    - `group describe <group>`: owner, committed offset and lag of each partition.
    - `broker pause <id>` and `broker resume <id>`: simulate a broker going down and coming back.
    - `shutdown`: orderly shutdown of the whole cluster.
- The client exits with 0 when the command succeeds and with 1 on an error or if it cannot connect.

Example:

```
./bin/mbcli 127.0.0.1:9000 topic create orders -p 3 -r 2
printf "order 1\norder 2\n" | ./bin/mbcli 127.0.0.1:9001 produce orders -k customer42 --acks all
./bin/mbcli 127.0.0.1:9002 consume orders -g billing --from-beginning
./bin/mbcli 127.0.0.1:9000 group describe billing
./bin/mbcli 127.0.0.1:9000 broker pause 2
./bin/mbcli 127.0.0.1:9000 broker resume 2
./bin/mbcli 127.0.0.1:9000 shutdown
```

## Run the tests

- Run `make test`
    - Runs the unit tests, the MPI layer test, the client and consumer-group integration tests (`tests/test_integration.sh`) and the cluster tests (`tests/test_cluster.sh`).
    - Each program prints how many checks passed; `make test` stops at the first one that fails.
    - With fewer than 3 cores: `make test MPIRUN_ARGS=--oversubscribe`.
- Run `make test-race`
    - Builds the log test with `-DSIN_PROTECCION` (the mutexes are removed) to show the race condition. It is expected to fail.
- `make test-mpi`, `make test-integration` and `make test-cluster` run each part separately.

## Metrics

- `bench/` has the measuring scenarios (brokers, partitions, hot key, consumers and replication):
    - `bash bench/run.sh` runs every scenario, 5 runs per point, and leaves the CSV files in `bench/results/`.
    - `python3 bench/analyze.py all` prints the medians, the speedup, the efficiency, Karp-Flatt and the Amdahl's law fit.
    - `python3 bench/plot.py` generates the SVG plots in `bench/results/plots/`.
- On Kabré: `scripts/kabre/kabre.sh bench`.