# Benchmark results

Each number is the median across a cell's runs; the tps range is the lowest and
highest run. Errors are summed over all runs.

## readonly

pgx exec mode: `simple`.

| target | tps | tps range | p50 | p95 | p99 | fence-fallback | runs | errors |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| direct | 35830 | 35417 to 35884 | 430µs | 620µs | 840µs | n/a | 3 | 0 |
| pgbouncer | 31873 | 31803 to 32067 | 500µs | 670µs | 780µs | n/a | 3 | 0 |
| pgpilot-strict | 14700 | 14635 to 14778 | 1.06ms | 1.45ms | 1.79ms | n/a | 3 | 0 |
| pgpilot-relaxed | 14805 | 14733 to 14901 | 1.05ms | 1.43ms | 1.78ms | n/a | 3 | 0 |

![throughput](throughput-readonly.svg)

![latency](latency-readonly.svg)

## mixed

pgx exec mode: `simple`.

| target | tps | tps range | p50 | p95 | p99 | fence-fallback | runs | errors |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| direct | 28035 | 27874 to 28086 | 430µs | 1.42ms | 1.94ms | n/a | 3 | 0 |
| pgbouncer | 24114 | 24024 to 24134 | 530µs | 1.42ms | 1.76ms | n/a | 3 | 0 |
| pgpilot-strict | 11781 | 11735 to 11825 | 1.19ms | 2.43ms | 3.33ms | 99.9% | 3 | 0 |
| pgpilot-relaxed | 11601 | 11562 to 11690 | 1.2ms | 2.49ms | 3.39ms | n/a | 3 | 0 |

![throughput](throughput-mixed.svg)

![latency](latency-mixed.svg)

## readonly-unnamed

pgx exec mode: `exec`.

| target | tps | tps range | p50 | p95 | p99 | fence-fallback | runs | errors |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| direct | 34997 | 34797 to 35084 | 440µs | 630µs | 840µs | n/a | 3 | 0 |
| pgbouncer | 31110 | 31045 to 31157 | 510µs | 680µs | 820µs | n/a | 3 | 0 |
| pgpilot-strict | 14332 | 14306 to 14367 | 1.08ms | 1.49ms | 1.84ms | n/a | 3 | 0 |
| pgpilot-relaxed | 14234 | 13954 to 14467 | 1.09ms | 1.51ms | 1.91ms | n/a | 3 | 0 |

![throughput](throughput-readonly-unnamed.svg)

![latency](latency-readonly-unnamed.svg)

## mixed-unnamed

pgx exec mode: `exec`.

| target | tps | tps range | p50 | p95 | p99 | fence-fallback | runs | errors |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| direct | 27840 | 27820 to 27868 | 430µs | 1.43ms | 1.95ms | n/a | 3 | 0 |
| pgbouncer | 23880 | 23681 to 23931 | 540µs | 1.43ms | 1.78ms | n/a | 3 | 0 |
| pgpilot-strict | 11532 | 11477 to 11623 | 1.21ms | 2.46ms | 3.37ms | 99.9% | 3 | 0 |
| pgpilot-relaxed | 11357 | 11356 to 11483 | 1.23ms | 2.54ms | 3.48ms | n/a | 3 | 0 |

![throughput](throughput-mixed-unnamed.svg)

![latency](latency-mixed-unnamed.svg)

## readonly-named

pgx exec mode: `cache-statement`.

| target | tps | tps range | p50 | p95 | p99 | fence-fallback | runs | errors |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| direct | 37440 | 37091 to 37475 | 410µs | 580µs | 780µs | n/a | 3 | 0 |
| pgbouncer | 30607 | 30554 to 30828 | 520µs | 690µs | 800µs | n/a | 3 | 0 |
| pgpilot-strict | 15245 | 15204 to 15423 | 1.01ms | 1.4ms | 1.75ms | n/a | 3 | 0 |
| pgpilot-relaxed | 15504 | 15420 to 15547 | 1ms | 1.37ms | 1.72ms | n/a | 3 | 0 |

![throughput](throughput-readonly-named.svg)

![latency](latency-readonly-named.svg)

## mixed-named

pgx exec mode: `cache-statement`.

| target | tps | tps range | p50 | p95 | p99 | fence-fallback | runs | errors |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| direct | 29340 | 29131 to 29474 | 410µs | 1.35ms | 1.86ms | n/a | 3 | 0 |
| pgbouncer | 24221 | 24038 to 24254 | 540µs | 1.36ms | 1.66ms | n/a | 3 | 0 |
| pgpilot-strict | 12484 | 12456 to 12532 | 1.11ms | 2.34ms | 3.24ms | 99.9% | 3 | 0 |
| pgpilot-relaxed | 12263 | 12219 to 12368 | 1.13ms | 2.41ms | 3.3ms | n/a | 3 | 0 |

![throughput](throughput-mixed-named.svg)

![latency](latency-mixed-named.svg)

## readonly-named-tls

pgx exec mode: `cache-statement`.

| target | tps | tps range | p50 | p95 | p99 | fence-fallback | runs | errors |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| direct | 36201 | 36086 to 36311 | 430µs | 600µs | 800µs | n/a | 3 | 0 |
| pgpilot-strict | 15234 | 15204 to 15635 | 1.01ms | 1.41ms | 1.8ms | n/a | 3 | 0 |

![throughput](throughput-readonly-named-tls.svg)

![latency](latency-readonly-named-tls.svg)

