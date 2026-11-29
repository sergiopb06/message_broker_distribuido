#!/usr/bin/env bash
# srun_launch.sh: an mpirun-compatible front end for `srun --mpi=pmi2`.
#
# On Kabré, mpirun cannot start ranks on a second node (its ORTE daemons never
# call back: "An ORTE daemon has unexpectedly failed after launch"), while srun
# with PMI2 can. env.sh points MPIRUN here inside a multi-node allocation, so the
# tests and the bench keep their mpirun command lines:
#
#   srun_launch.sh [--map-by node] [-x VAR]... -np N program [args...]
#
#   -np N / -n N      -> -n N
#   --map-by node     -> --ntasks-per-node=1 (one broker per node)
#   -x VAR            -> dropped: srun exports the whole environment
#   --version         -> the version of the MPI library (what mpirun would print)
#
# SIGINT/SIGTERM become a SIGTERM to srun: srun alone takes a single SIGINT as
# "print the task status", not as "stop".

set -u

if [ "${1:-}" = --version ]; then
    exec mpirun --version
fi

args=(--mpi=pmi2 --kill-on-bad-exit=1)
if [ -n "${SLURM_CPUS_PER_TASK:-}" ]; then
    args+=(--cpus-per-task="$SLURM_CPUS_PER_TASK")
fi
while [ $# -gt 0 ]; do
    case $1 in
        -np|-n|--np) args+=(-n "$2"); shift 2 ;;
        --map-by)
            [ "$2" = node ] && args+=(--ntasks-per-node=1)
            shift 2 ;;
        --map-by=node) args+=(--ntasks-per-node=1); shift ;;
        -x) shift 2 ;;
        --) shift; break ;;
        -*) echo "srun_launch.sh: unsupported launcher option $1" >&2; exit 2 ;;
        *) break ;;
    esac
done
if [ $# -eq 0 ]; then
    echo "srun_launch.sh: no program to launch" >&2
    exit 2
fi

srun "${args[@]}" "$@" &
srun_pid=$!
trap 'kill -TERM "$srun_pid" 2>/dev/null' INT TERM
while :; do
    wait "$srun_pid"
    rc=$?
    # wait returns early (>128) when a trapped signal arrives: wait again for srun.
    kill -0 "$srun_pid" 2>/dev/null || break
done
exit "$rc"
