# Benchmarks

Performance claims must include the exact command, commit, hardware, operating
system, input shape, and raw output. Generated volume math is not a benchmark.

Run the local bootstrap benchmark several times:

```bash
python -m apogee demo --no-serve
```

Do not commit a result from a machine under unrelated load. The initial local
run is a correctness/bootstrap measurement, not a production throughput claim.
