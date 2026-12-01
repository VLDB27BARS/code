# HRKV

HRKV is a C++ prototype for hierarchical redundancy and BARS repair scheduling in a Memcached-based KV store. It runs on a single Linux machine and supports reads, writes, updates, deletion, and repair.

MySQL asynchronously backs up values and metadata. Normal repair is independent of MySQL; database reads are reserved for recovery when coding cannot restore the data.

## Build

Requirements: Linux x86_64, Python 3.9+, CMake 3.22+, and a C++17 compiler.

```sh
sudo apt-get install build-essential cmake autoconf automake libtool pkg-config libssl-dev memcached python3
python3 tools/fetch_mysql.py
cmake -S . -B build -DHRKV_MYSQL_ROOT="$PWD/runtime/dependencies/mysql-8.4.7-linux-glibc2.28-x86_64-minimal"
cmake --build build -j2
ctest --test-dir build --output-on-failure
```

## Run

```sh
# Start local storage, backup, and repair workers
python3 tools/local_cluster.py start --with-mysql --with-workers

# Basic request benchmark: Ideal, Rep3, RS, or HRKV
python3 tools/benchmark.py --mode HRKV --workload W50R50 --requests 2000

# Prepare data and compare the six repair methods
python3 tools/run_repair.py --prepare --objects 50000 --method all --profile 4x --erase

# Stop local services
python3 tools/local_cluster.py stop --with-mysql
```

Use `--help` on either experiment script for additional options.

## Configuration

`configs/local.json` defaults to 36 local storage instances, coding `(4,2,2,2)`, 1 MiB blocks, and 1 KiB values. The profiles in `configs/bandwidth/` cover 250–1000, 125–1000, and 100–1000 Mbps. They are planner inputs; the local launcher does not enforce bandwidth limits.

Generated data and results are stored under `runtime/` and `results/`. Bundled dependencies retain their upstream license notices.
