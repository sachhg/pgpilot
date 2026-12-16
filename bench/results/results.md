# Benchmark results

## mixed

| target | tps | p50 | p95 | p99 | fence-fallback |
| --- | ---: | ---: | ---: | ---: | ---: |
| direct | 19566 | 600µs | 2.09ms | 2.93ms | n/a |
| pgbouncer | 16160 | 790µs | 2.03ms | 2.63ms | n/a |
| pgpilot-strict | 8879 | 1.53ms | 3.4ms | 4.74ms | 99.8% |
| pgpilot-relaxed | 8850 | 1.54ms | 3.43ms | 4.62ms | n/a |

![throughput](throughput-mixed.svg)

![latency](latency-mixed.svg)

## readonly

| target | tps | p50 | p95 | p99 | fence-fallback |
| --- | ---: | ---: | ---: | ---: | ---: |
| direct | 26263 | 580µs | 870µs | 1.3ms | n/a |
| pgbouncer | 22874 | 680µs | 950µs | 1.19ms | n/a |
| pgpilot-strict | 11462 | 1.34ms | 1.92ms | 2.6ms | n/a |
| pgpilot-relaxed | 11433 | 1.33ms | 1.99ms | 2.69ms | n/a |

![throughput](throughput-readonly.svg)

![latency](latency-readonly.svg)

