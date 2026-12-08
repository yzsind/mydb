# MyDB vs. MySQL performance

> Historical measurement: MyDB names, build identities and settings below
> identify the tested pre-rename revision. These results have not been rerun
> under the wodenbase name. See [current source changes](current-source.md).

**December 1, 2026 · MyDB 1.0.5 vs. MySQL 8.0.46**

At SF=10, the MySQL-to-MyDB elapsed-time ratios were **23.69x** across 22
matching TPC-H queries, **47.04x** across 87 matching TPC-DS files, and
**10.40x** for TPC-H bulk import.

## Analytics

Lower elapsed time is better. Speedup is MySQL time divided by MyDB time.

| Workload | Scope | MyDB | MySQL | Speedup |
| --- | ---: | ---: | ---: | ---: |
| TPC-H query medians | SF=1, 22/22 matching | 1.939 s | 29.551 s | **15.24x** |
| TPC-H query medians | SF=10, 22/22 matching | 51.334 s | 1,216.016 s | **23.69x** |
| TPC-DS matching files | SF=1, 92/99 matching | 11.389 s | 496.293 s | **43.58x** |
| TPC-DS matching files | SF=10, 87/99 matching | 98.098 s | 4,614.178 s | **47.04x** |

| Workload | MyDB completed | MySQL completed | Matching results | MyDB faster among matches |
| --- | ---: | ---: | ---: | ---: |
| TPC-H SF=1 | 22/22 | 22/22 | 22/22 | 22/22 |
| TPC-H SF=10 | 22/22 | 22/22 | 22/22 | 22/22 |
| TPC-DS SF=1 | 99/99 | 92/99 | 92/99 | 84/92 |
| TPC-DS SF=10 | 99/99 | 87/99 | 87/99 | 84/87 |

MySQL reported seven TPC-DS errors at each scale and reached the time limit
on five SF=10 files.

## Transactions and loading

Higher throughput is better. Throughput ratios divide MyDB by MySQL. sysbench
used 100 million rows and 20 clients. BenchmarkSQL used 10 warehouses and
20 terminals.

Read-write throughput, P95 latency, and sysbench prepare timings were updated
on December 7, 2026. Other measurements below are from the original runs.

| Workload | MyDB | MySQL | Throughput ratio |
| --- | ---: | ---: | ---: |
| Point select | 362,228.65 queries/s | 209,711.14 queries/s | **1.73x** |
| Read only | 15,422.48 transactions/s | 7,950.51 transactions/s | **1.94x** |
| Read write | 6,644.94 transactions/s | 4,779.68 transactions/s | **1.39x** |
| TPC-C-derived New-Order | 136,094.80 committed/min | 117,943.00 committed/min | **1.15x** |

| P95 latency | MyDB | MySQL |
| --- | ---: | ---: |
| Point select | 0.12 ms | 0.17 ms |
| Read only | 2.18 ms | 4.25 ms |
| Read write | 4.65 ms | 6.19 ms |
| New-Order | 9 ms | 11 ms |

The original sysbench runs reported zero errors and zero reconnects for both
engines. Both BenchmarkSQL runs recorded zero transaction errors and passed
all eight business consistency checks.

Read-write per-minute throughput is omitted because it was not supplied with
the updated measurement.

| Loading workload | MyDB | MySQL | Speedup |
| --- | ---: | ---: | ---: |
| TPC-H SF=10 import | 35.617 s | 370.317 s | **10.40x** |
| sysbench prepare, 100M rows | 96.327 s | 145.381 s | **1.51x** |

TPC-H import timed the eight `LOAD DATA LOCAL INFILE` uploads and their durable
commits. Secondary-index creation and ANALYZE ran afterward. sysbench prepare
also timed secondary-index creation.

## Per-query comparison

TPC-H reports the median of three timed runs after one warmup. TPC-DS reports
one execution per query file, with no explicit query warmup. Both engines
loaded the same source data for each analytical suite and scale. Table row
counts were verified before queries ran.

Result comparison rounds numeric values to four decimal places. TPC-H also
checks result stability across the warmup and all three measured runs.
TPC-DS compares normalized rows as a multiset and restarts the test instance
after a failed execution. Totals and ratios cover successful matching results.
The query tables show seconds. Ratios use the recorded timings before display
rounding. `Timeout` marks the 600-second TPC-H or 300-second TPC-DS limit.
`Error` marks an execution failure. A ratio below 1x favors MySQL.

<details>
<summary>TPC-H — all 22 queries, SF=1 and SF=10</summary>

| Query | SF=1 MyDB (s) | SF=1 MySQL (s) | Speedup | SF=10 MyDB (s) | SF=10 MySQL (s) | Speedup |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Q1 | 0.141 | 8.793 | **62.50x** | 1.421 | 104.582 | **73.57x** |
| Q2 | 0.032 | 0.087 | **2.69x** | 0.134 | 0.887 | **6.60x** |
| Q3 | 0.096 | 1.365 | **14.23x** | 2.669 | 80.012 | **29.98x** |
| Q4 | 0.051 | 0.317 | **6.23x** | 4.933 | 18.974 | **3.85x** |
| Q5 | 0.092 | 0.868 | **9.40x** | 3.577 | 13.174 | **3.68x** |
| Q6 | 0.062 | 1.553 | **25.01x** | 0.667 | 34.452 | **51.69x** |
| Q7 | 0.116 | 1.494 | **12.90x** | 2.344 | 277.904 | **118.58x** |
| Q8 | 0.103 | 2.010 | **19.48x** | 3.688 | 67.309 | **18.25x** |
| Q9 | 0.197 | 1.608 | **8.17x** | 5.384 | 229.031 | **42.54x** |
| Q10 | 0.148 | 1.198 | **8.07x** | 7.483 | 33.521 | **4.48x** |
| Q11 | 0.032 | 0.127 | **3.90x** | 0.258 | 2.304 | **8.95x** |
| Q12 | 0.107 | 2.215 | **20.65x** | 3.739 | 44.189 | **11.82x** |
| Q13 | 0.073 | 2.898 | **39.72x** | 0.872 | 42.096 | **48.25x** |
| Q14 | 0.070 | 0.249 | **3.54x** | 2.486 | 11.826 | **4.76x** |
| Q15 | 0.058 | 0.557 | **9.61x** | 0.664 | 24.956 | **37.57x** |
| Q16 | 0.127 | 0.315 | **2.48x** | 0.449 | 2.613 | **5.82x** |
| Q17 | 0.010 | 0.239 | **24.86x** | 0.155 | 2.768 | **17.80x** |
| Q18 | 0.082 | 2.027 | **24.67x** | 1.054 | 76.486 | **72.59x** |
| Q19 | 0.017 | 0.104 | **6.17x** | 0.207 | 1.437 | **6.93x** |
| Q20 | 0.098 | 0.213 | **2.17x** | 4.099 | 29.349 | **7.16x** |
| Q21 | 0.208 | 1.176 | **5.65x** | 4.937 | 116.728 | **23.65x** |
| Q22 | 0.017 | 0.138 | **8.13x** | 0.115 | 1.417 | **12.27x** |

</details>

<details>
<summary>TPC-DS — all 99 query files, SF=1 and SF=10</summary>

| Query | SF=1 MyDB (s) | SF=1 MySQL (s) | Speedup | SF=10 MyDB (s) | SF=10 MySQL (s) | Speedup |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Q1 | 0.048 | 40.579 | **843.47x** | 0.478 | Timeout | — |
| Q2 | 0.147 | Error | — | 2.275 | Error | — |
| Q3 | 0.020 | 0.015 | 0.77x | 0.152 | 0.056 | 0.37x |
| Q4 | 0.841 | 96.787 | **115.09x** | 8.633 | Timeout | — |
| Q5 | 0.065 | 14.218 | **219.25x** | 1.038 | 189.447 | **182.46x** |
| Q6 | 0.298 | 62.389 | **209.08x** | 3.177 | Timeout | — |
| Q7 | 0.087 | 3.501 | **40.21x** | 1.075 | 134.655 | **125.21x** |
| Q8 | 0.046 | 0.371 | **8.01x** | 0.104 | 207.080 | **1989.23x** |
| Q9 | 0.127 | 5.438 | **42.65x** | 1.178 | 54.670 | **46.42x** |
| Q10 | 0.076 | 0.095 | **1.26x** | 0.577 | 20.021 | **34.69x** |
| Q11 | 0.451 | 66.041 | **146.59x** | 4.798 | Timeout | — |
| Q12 | 0.037 | 0.050 | **1.36x** | 0.286 | 3.518 | **12.29x** |
| Q13 | 0.107 | 2.018 | **18.92x** | 0.881 | 104.089 | **118.14x** |
| Q14 | 1.385 | Error | — | 10.876 | Error | — |
| Q15 | 0.061 | 0.380 | **6.28x** | 0.327 | 5.983 | **18.29x** |
| Q16 | 0.045 | 1.108 | **24.68x** | 0.248 | 16.320 | **65.92x** |
| Q17 | 0.120 | 0.666 | **5.55x** | 1.582 | 124.752 | **78.88x** |
| Q18 | 0.116 | 0.926 | **7.97x** | 0.603 | 20.532 | **34.05x** |
| Q19 | 0.047 | 0.590 | **12.63x** | 0.535 | 4.877 | **9.11x** |
| Q20 | 0.045 | 0.086 | **1.91x** | 0.212 | 5.018 | **23.65x** |
| Q21 | 0.122 | 0.283 | **2.32x** | 1.543 | 4.250 | **2.75x** |
| Q22 | 0.148 | 6.049 | **40.82x** | 1.615 | 100.621 | **62.30x** |
| Q23 | 0.626 | Error | — | 8.988 | Error | — |
| Q24 | 0.062 | 0.065 | **1.04x** | 0.665 | 35.490 | **53.38x** |
| Q25 | 0.067 | 0.420 | **6.25x** | 0.466 | 5.061 | **10.85x** |
| Q26 | 0.042 | 5.432 | **128.69x** | 0.360 | 76.503 | **212.42x** |
| Q27 | 0.072 | 3.311 | **46.26x** | 0.786 | 59.025 | **75.08x** |
| Q28 | 0.244 | 4.482 | **18.35x** | 2.506 | 44.764 | **17.86x** |
| Q29 | 0.083 | 0.136 | **1.64x** | 0.662 | 4.564 | **6.90x** |
| Q30 | 0.039 | 0.103 | **2.61x** | 0.187 | 4.334 | **23.14x** |
| Q31 | 0.075 | 27.166 | **362.96x** | 0.632 | Timeout | — |
| Q32 | 0.018 | 0.027 | **1.55x** | 0.227 | 4.494 | **19.76x** |
| Q33 | 0.054 | 0.215 | **4.00x** | 0.629 | 8.846 | **14.06x** |
| Q34 | 0.072 | 1.677 | **23.45x** | 0.352 | 52.908 | **150.17x** |
| Q35 | 0.130 | 12.044 | **92.94x** | 1.170 | 90.375 | **77.27x** |
| Q36 | 0.112 | 3.110 | **27.87x** | 0.632 | 67.353 | **106.50x** |
| Q37 | 0.014 | 0.006 | 0.44x | 0.036 | 0.074 | **2.06x** |
| Q38 | 0.228 | 2.886 | **12.66x** | 2.109 | 108.747 | **51.57x** |
| Q39 | 0.345 | 4.460 | **12.94x** | 3.769 | 78.176 | **20.74x** |
| Q40 | 0.039 | 0.121 | **3.12x** | 0.224 | 59.665 | **265.99x** |
| Q41 | 0.012 | 1.233 | **101.40x** | 0.029 | 65.266 | **2238.44x** |
| Q42 | 0.028 | 0.033 | **1.18x** | 0.297 | 10.892 | **36.67x** |
| Q43 | 0.076 | 11.913 | **157.51x** | 0.408 | 60.795 | **148.83x** |
| Q44 | 0.187 | 1.611 | **8.60x** | 0.919 | 4.318 | **4.70x** |
| Q45 | 0.076 | 0.118 | **1.55x** | 0.603 | 6.863 | **11.38x** |
| Q46 | 0.100 | 2.065 | **20.68x** | 0.526 | 37.499 | **71.32x** |
| Q47 | 0.506 | 15.713 | **31.08x** | 1.947 | 196.125 | **100.72x** |
| Q48 | 0.140 | 1.561 | **11.13x** | 0.922 | 87.028 | **94.39x** |
| Q49 | 0.076 | Error | — | 1.601 | Error | — |
| Q50 | 0.033 | 0.094 | **2.83x** | 0.512 | 0.964 | **1.88x** |
| Q51 | 0.997 | Error | — | 12.187 | Error | — |
| Q52 | 0.029 | 0.054 | **1.83x** | 0.301 | 6.497 | **21.58x** |
| Q53 | 0.071 | 0.631 | **8.88x** | 0.383 | 2.771 | **7.23x** |
| Q54 | 0.043 | Error | — | 0.366 | Error | — |
| Q55 | 0.028 | 0.051 | **1.83x** | 0.300 | 6.258 | **20.83x** |
| Q56 | 0.042 | 0.562 | **13.24x** | 0.484 | 8.134 | **16.82x** |
| Q57 | 0.239 | 9.671 | **40.50x** | 1.396 | 108.840 | **77.96x** |
| Q58 | 0.098 | 0.127 | **1.29x** | 0.619 | 1.168 | **1.89x** |
| Q59 | 0.156 | 5.955 | **38.25x** | 1.200 | 63.600 | **53.01x** |
| Q60 | 0.055 | 0.861 | **15.58x** | 0.537 | 10.635 | **19.79x** |
| Q61 | 0.039 | 0.008 | 0.19x | 0.023 | 0.008 | 0.35x |
| Q62 | 0.032 | 0.705 | **21.97x** | 0.203 | 12.288 | **60.51x** |
| Q63 | 0.061 | 0.263 | **4.30x** | 0.371 | 2.723 | **7.35x** |
| Q64 | 0.761 | 0.688 | 0.90x | 1.972 | 17.143 | **8.69x** |
| Q65 | 0.085 | 2.991 | **35.36x** | 2.241 | 96.877 | **43.23x** |
| Q66 | 0.117 | 1.636 | **14.04x** | 0.601 | 81.765 | **136.05x** |
| Q67 | 0.370 | 6.600 | **17.82x** | 16.775 | 195.308 | **11.64x** |
| Q68 | 0.080 | 0.535 | **6.66x** | 0.426 | 32.076 | **75.28x** |
| Q69 | 0.070 | 0.216 | **3.06x** | 0.558 | 39.056 | **70.03x** |
| Q70 | 0.102 | 3.690 | **36.32x** | 0.746 | 208.308 | **279.25x** |
| Q71 | 0.066 | 0.529 | **8.06x** | 0.566 | 16.815 | **29.72x** |
| Q72 | 0.248 | 1.490 | **6.01x** | 4.663 | 45.627 | **9.78x** |
| Q73 | 0.040 | 0.487 | **12.17x** | 0.334 | 51.545 | **154.44x** |
| Q74 | 0.321 | 9.404 | **29.34x** | 3.424 | 224.622 | **65.61x** |
| Q75 | 0.306 | 2.976 | **9.73x** | 4.981 | 38.687 | **7.77x** |
| Q76 | 0.077 | 0.906 | **11.76x** | 1.614 | 18.295 | **11.34x** |
| Q77 | 0.046 | 0.329 | **7.18x** | 1.260 | 15.034 | **11.93x** |
| Q78 | 0.700 | 23.153 | **33.08x** | 4.001 | 287.497 | **71.86x** |
| Q79 | 0.115 | 3.972 | **34.67x** | 0.658 | 134.281 | **204.11x** |
| Q80 | 0.114 | 0.542 | **4.76x** | 0.789 | 10.122 | **12.84x** |
| Q81 | 0.044 | 0.169 | **3.87x** | 0.287 | 15.469 | **53.98x** |
| Q82 | 0.028 | 0.021 | 0.76x | 0.105 | 2.276 | **21.58x** |
| Q83 | 0.076 | 0.039 | 0.51x | 0.507 | 0.537 | **1.06x** |
| Q84 | 0.031 | 0.012 | 0.38x | 0.088 | 0.200 | **2.28x** |
| Q85 | 0.085 | 0.190 | **2.22x** | 0.417 | 5.200 | **12.46x** |
| Q86 | 0.037 | 0.638 | **17.16x** | 0.294 | 15.430 | **52.54x** |
| Q87 | 0.264 | 2.836 | **10.76x** | 2.469 | 108.347 | **43.89x** |
| Q88 | 0.128 | 1.809 | **14.13x** | 3.995 | 154.445 | **38.66x** |
| Q89 | 0.084 | 0.795 | **9.51x** | 1.499 | 117.942 | **78.69x** |
| Q90 | 0.087 | 1.526 | **17.61x** | 0.731 | 16.333 | **22.35x** |
| Q91 | 0.044 | 0.017 | 0.38x | 0.179 | 2.055 | **11.46x** |
| Q92 | 0.017 | 0.096 | **5.73x** | 0.120 | 0.143 | **1.19x** |
| Q93 | 0.033 | 0.047 | **1.42x** | 0.681 | 0.634 | 0.93x |
| Q94 | 0.033 | 0.429 | **12.99x** | 0.377 | 7.023 | **18.62x** |
| Q95 | 0.036 | 4.748 | **133.17x** | 0.240 | 161.440 | **672.39x** |
| Q96 | 0.031 | 0.122 | **3.91x** | 0.937 | 19.334 | **20.63x** |
| Q97 | 0.196 | Error | — | 2.517 | Error | — |
| Q98 | 0.067 | 0.298 | **4.46x** | 0.581 | 3.468 | **5.97x** |
| Q99 | 0.042 | 1.879 | **45.11x** | 0.266 | 81.903 | **307.98x** |

</details>

## Test conditions

- Both engines ran sequentially on one 16-vCPU Intel Xeon Platinum 8369B host
  with Ubuntu 24.04 x86-64 and NVMe storage (ext4). Clients connected over
  loopback. MyDB used the Linux x86-64 binary from the
  [v1.0.5 release](https://github.com/yzsind/wodenbase/releases/tag/v1.0.5).
- Each test instance had a 10 GiB cgroup memory limit and no swap. MyDB used
  an 8 GiB memory target and MySQL an 8 GiB InnoDB buffer pool. Both used
  READ COMMITTED, synchronous durable commits, and disabled MySQL-format
  binlogging. MyDB analytics used automatic zone maps and a query parallel
  degree of 16.
- sysbench 1.0.20 used ten tables of ten million rows, prepared statements,
  and the `special` access distribution with seed 20261023. Performance Schema
  was disabled for both engines. Each workload used a 60-second warmup and
  one 600-second measurement.
- BenchmarkSQL 5.1 used MySQL Connector/J 8.0.16 and a New-Order, Payment,
  Order-Status, Delivery, and Stock-Level mix of 45/43/4/4/4. Each engine ran
  a 120-second warmup and a 600-second measurement. New-Order throughput
  counts commits inside that window, excluding expected rollbacks and
  transactions that finished during drain.

Cache histories and memory management differ by engine. These are
workload-specific measurements without confidence intervals. TPC-derived
measurements are unaudited.
