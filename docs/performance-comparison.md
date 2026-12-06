# MyDB vs. MySQL performance

**December 6, 2026 · MyDB 1.0.7 vs. MySQL 8.0.46**

At SF=10, the MySQL-to-MyDB elapsed-time ratios were **19.40x** across 22
matching TPC-H queries, **48.79x** across 87 matching TPC-DS files, and
**13.86x** for TPC-H bulk import.

## Analytics

Lower elapsed time is better. Speedup is MySQL time divided by MyDB time.

| Workload | Scope | MyDB | MySQL | Speedup |
| --- | ---: | ---: | ---: | ---: |
| TPC-H query medians | SF=1, 22/22 matching | 1.988 s | 28.850 s | **14.51x** |
| TPC-H query medians | SF=10, 22/22 matching | 51.270 s | 994.471 s | **19.40x** |
| TPC-DS matching files | SF=1, 92/99 matching | 12.030 s | 500.881 s | **41.64x** |
| TPC-DS matching files | SF=10, 87/99 matching | 98.255 s | 4,794.212 s | **48.79x** |

| Workload | MyDB completed | MySQL completed | Matching results | MyDB faster among matches |
| --- | ---: | ---: | ---: | ---: |
| TPC-H SF=1 | 22/22 | 22/22 | 22/22 | 22/22 |
| TPC-H SF=10 | 22/22 | 22/22 | 22/22 | 22/22 |
| TPC-DS SF=1 | 99/99 | 92/99 | 92/99 | 82/92 |
| TPC-DS SF=10 | 99/99 | 87/99 | 87/99 | 85/87 |

MySQL reported seven TPC-DS errors at each scale and timed out on five SF=10
files.

The 10 GiB cgroup memory limit killed the MyDB instance during Q7 on the
initial TPC-H SF=10 run. MyDB completed all 22 queries on a full rerun with
the same settings. The MyDB TPC-H SF=10 timings use that rerun.

## Transactions and loading

Higher throughput is better. Throughput ratios divide MyDB by MySQL. sysbench
used 100 million rows and 20 clients. BenchmarkSQL used 10 warehouses and
20 terminals.

| Workload | MyDB | MySQL | Throughput ratio |
| --- | ---: | ---: | ---: |
| Point select | 326,606.60 queries/s | 309,260.14 queries/s | **1.06x** |
| Read only | 14,189.45 transactions/s | 10,237.86 transactions/s | **1.39x** |
| Read write | 6,666.73 transactions/s | 6,069.93 transactions/s | **1.10x** |
| TPC-C-derived New-Order | 126,448.10 committed/min | 116,264.20 committed/min | **1.09x** |

| P95 latency | MyDB | MySQL |
| --- | ---: | ---: |
| Point select | 0.14 ms | 0.11 ms |
| Read only | 2.39 ms | 3.25 ms |
| Read write | 4.65 ms | 5.09 ms |
| New-Order | 9 ms | 11 ms |

sysbench reported zero errors and zero reconnects for both engines. Both
BenchmarkSQL runs recorded zero transaction errors and passed all eight
business consistency checks.

Read-write throughput varied over the measured window. The first and last
minute interval averages were 7,073 / 6,573 TPS for MyDB and 6,037 / 6,149 TPS
for MySQL. The throughput table uses the full 600 seconds.

| Loading workload | MyDB | MySQL | Speedup |
| --- | ---: | ---: | ---: |
| TPC-H SF=10 import | 27.121 s | 375.888 s | **13.86x** |
| sysbench prepare, 100M rows | 94.161 s | 141.341 s | **1.50x** |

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
| Q1 | 0.147 | 8.797 | **60.03x** | 1.497 | 105.861 | **70.73x** |
| Q2 | 0.036 | 0.087 | **2.39x** | 0.131 | 0.891 | **6.78x** |
| Q3 | 0.094 | 1.356 | **14.44x** | 2.626 | 84.080 | **32.02x** |
| Q4 | 0.051 | 0.304 | **6.00x** | 4.694 | 19.130 | **4.08x** |
| Q5 | 0.096 | 0.864 | **8.96x** | 2.735 | 13.515 | **4.94x** |
| Q6 | 0.062 | 1.559 | **25.17x** | 0.692 | 36.581 | **52.90x** |
| Q7 | 0.120 | 0.853 | **7.10x** | 2.549 | 23.018 | **9.03x** |
| Q8 | 0.100 | 1.823 | **18.23x** | 3.586 | 68.776 | **19.18x** |
| Q9 | 0.203 | 1.868 | **9.18x** | 5.435 | 239.210 | **44.01x** |
| Q10 | 0.147 | 1.191 | **8.12x** | 7.875 | 34.479 | **4.38x** |
| Q11 | 0.034 | 0.127 | **3.76x** | 0.253 | 2.333 | **9.21x** |
| Q12 | 0.111 | 2.187 | **19.65x** | 3.049 | 46.979 | **15.41x** |
| Q13 | 0.074 | 2.840 | **38.18x** | 0.861 | 42.935 | **49.87x** |
| Q14 | 0.071 | 0.259 | **3.63x** | 3.157 | 11.979 | **3.79x** |
| Q15 | 0.058 | 0.540 | **9.30x** | 0.674 | 25.701 | **38.13x** |
| Q16 | 0.124 | 0.314 | **2.54x** | 0.462 | 2.659 | **5.76x** |
| Q17 | 0.010 | 0.242 | **23.76x** | 0.136 | 2.802 | **20.63x** |
| Q18 | 0.087 | 2.016 | **23.30x** | 1.390 | 79.909 | **57.50x** |
| Q19 | 0.018 | 0.105 | **5.91x** | 0.213 | 1.452 | **6.81x** |
| Q20 | 0.107 | 0.216 | **2.02x** | 3.349 | 31.085 | **9.28x** |
| Q21 | 0.220 | 1.163 | **5.28x** | 5.792 | 119.676 | **20.66x** |
| Q22 | 0.018 | 0.138 | **7.75x** | 0.113 | 1.422 | **12.57x** |

</details>

<details>
<summary>TPC-DS — all 99 query files, SF=1 and SF=10</summary>

| Query | SF=1 MyDB (s) | SF=1 MySQL (s) | Speedup | SF=10 MyDB (s) | SF=10 MySQL (s) | Speedup |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Q1 | 0.050 | 41.570 | **834.05x** | 0.462 | Timeout | — |
| Q2 | 0.187 | Error | — | 3.555 | Error | — |
| Q3 | 0.020 | 0.016 | 0.78x | 0.139 | 0.055 | 0.39x |
| Q4 | 0.842 | 97.631 | **115.92x** | 9.210 | Timeout | — |
| Q5 | 0.074 | 14.214 | **192.49x** | 1.039 | 189.167 | **182.05x** |
| Q6 | 0.329 | 63.318 | **192.55x** | 3.222 | Timeout | — |
| Q7 | 0.075 | 3.639 | **48.50x** | 1.212 | 138.584 | **114.30x** |
| Q8 | 0.049 | 0.377 | **7.71x** | 0.101 | 231.360 | **2296.12x** |
| Q9 | 0.129 | 5.462 | **42.35x** | 1.191 | 55.410 | **46.52x** |
| Q10 | 0.082 | 0.099 | **1.21x** | 0.574 | 20.283 | **35.31x** |
| Q11 | 0.470 | 66.915 | **142.52x** | 5.003 | Timeout | — |
| Q12 | 0.040 | 0.051 | **1.29x** | 0.297 | 3.511 | **11.82x** |
| Q13 | 0.111 | 2.059 | **18.55x** | 0.862 | 101.254 | **117.51x** |
| Q14 | 1.394 | Error | — | 11.372 | Error | — |
| Q15 | 0.064 | 0.379 | **5.88x** | 0.334 | 5.978 | **17.91x** |
| Q16 | 0.038 | 1.103 | **28.77x** | 0.243 | 16.156 | **66.38x** |
| Q17 | 0.126 | 0.661 | **5.26x** | 1.684 | 120.511 | **71.58x** |
| Q18 | 0.118 | 0.904 | **7.66x** | 0.640 | 20.418 | **31.90x** |
| Q19 | 0.051 | 0.573 | **11.33x** | 0.830 | 4.832 | **5.82x** |
| Q20 | 0.046 | 0.085 | **1.86x** | 0.224 | 5.412 | **24.11x** |
| Q21 | 0.126 | 0.275 | **2.18x** | 1.514 | 4.251 | **2.81x** |
| Q22 | 0.178 | 6.018 | **33.78x** | 1.539 | 99.675 | **64.75x** |
| Q23 | 0.646 | Error | — | 9.203 | Error | — |
| Q24 | 0.096 | 0.066 | 0.69x | 0.741 | 35.665 | **48.10x** |
| Q25 | 0.079 | 0.423 | **5.38x** | 0.491 | 5.403 | **11.00x** |
| Q26 | 0.043 | 5.390 | **124.99x** | 0.336 | 79.105 | **235.63x** |
| Q27 | 0.075 | 3.354 | **44.78x** | 0.779 | 57.822 | **74.27x** |
| Q28 | 0.253 | 4.485 | **17.70x** | 2.532 | 44.825 | **17.70x** |
| Q29 | 0.090 | 0.132 | **1.47x** | 0.590 | 4.990 | **8.46x** |
| Q30 | 0.040 | 0.104 | **2.57x** | 0.176 | 4.369 | **24.83x** |
| Q31 | 0.077 | 27.189 | **354.82x** | 0.581 | Timeout | — |
| Q32 | 0.019 | 0.027 | **1.46x** | 0.250 | 4.680 | **18.72x** |
| Q33 | 0.055 | 0.219 | **3.95x** | 0.565 | 9.140 | **16.17x** |
| Q34 | 0.065 | 1.668 | **25.52x** | 0.377 | 54.292 | **143.98x** |
| Q35 | 0.143 | 12.097 | **84.54x** | 1.075 | 92.845 | **86.39x** |
| Q36 | 0.117 | 3.197 | **27.37x** | 0.582 | 69.748 | **119.85x** |
| Q37 | 0.015 | 0.006 | 0.44x | 0.035 | 0.071 | **2.01x** |
| Q38 | 0.225 | 2.862 | **12.70x** | 2.145 | 110.943 | **51.71x** |
| Q39 | 0.360 | 4.469 | **12.41x** | 3.935 | 77.991 | **19.82x** |
| Q40 | 0.039 | 0.122 | **3.11x** | 0.203 | 55.668 | **274.39x** |
| Q41 | 0.014 | 1.226 | **90.67x** | 0.032 | 65.680 | **2023.78x** |
| Q42 | 0.029 | 0.033 | **1.15x** | 0.306 | 12.464 | **40.69x** |
| Q43 | 0.071 | 12.051 | **170.30x** | 0.424 | 59.432 | **140.05x** |
| Q44 | 0.194 | 1.617 | **8.33x** | 0.942 | 4.299 | **4.56x** |
| Q45 | 0.074 | 0.118 | **1.61x** | 0.596 | 8.589 | **14.40x** |
| Q46 | 0.102 | 2.070 | **20.39x** | 0.534 | 38.208 | **71.53x** |
| Q47 | 0.544 | 15.753 | **28.98x** | 1.905 | 194.656 | **102.17x** |
| Q48 | 0.138 | 1.565 | **11.34x** | 0.896 | 87.620 | **97.76x** |
| Q49 | 0.058 | Error | — | 1.464 | Error | — |
| Q50 | 0.035 | 0.094 | **2.67x** | 0.496 | 1.667 | **3.36x** |
| Q51 | 1.037 | Error | — | 12.209 | Error | — |
| Q52 | 0.030 | 0.054 | **1.81x** | 0.311 | 6.686 | **21.52x** |
| Q53 | 0.065 | 0.642 | **9.90x** | 0.388 | 2.816 | **7.26x** |
| Q54 | 0.046 | Error | — | 0.336 | Error | — |
| Q55 | 0.030 | 0.052 | **1.70x** | 0.309 | 6.244 | **20.18x** |
| Q56 | 0.045 | 0.577 | **12.88x** | 0.490 | 7.565 | **15.43x** |
| Q57 | 0.250 | 9.718 | **38.94x** | 1.254 | 107.848 | **85.98x** |
| Q58 | 0.101 | 0.131 | **1.30x** | 0.505 | 1.845 | **3.65x** |
| Q59 | 0.157 | 5.951 | **37.88x** | 1.306 | 127.743 | **97.78x** |
| Q60 | 0.057 | 0.869 | **15.20x** | 0.530 | 11.362 | **21.42x** |
| Q61 | 0.040 | 0.009 | 0.22x | 0.023 | 0.009 | 0.40x |
| Q62 | 0.034 | 0.726 | **21.61x** | 0.214 | 16.102 | **75.16x** |
| Q63 | 0.078 | 0.265 | **3.41x** | 0.382 | 104.858 | **274.43x** |
| Q64 | 0.995 | 0.700 | 0.70x | 3.111 | 24.834 | **7.98x** |
| Q65 | 0.086 | 3.120 | **36.15x** | 2.102 | 81.493 | **38.78x** |
| Q66 | 0.123 | 1.681 | **13.62x** | 0.528 | 94.677 | **179.23x** |
| Q67 | 0.372 | 6.654 | **17.91x** | 16.404 | 191.889 | **11.70x** |
| Q68 | 0.079 | 0.549 | **6.95x** | 0.636 | 30.571 | **48.05x** |
| Q69 | 0.078 | 0.248 | **3.16x** | 0.617 | 12.881 | **20.87x** |
| Q70 | 0.106 | 3.747 | **35.44x** | 0.900 | 205.763 | **228.71x** |
| Q71 | 0.067 | 0.538 | **8.01x** | 0.758 | 16.562 | **21.84x** |
| Q72 | 0.269 | 1.520 | **5.65x** | 4.899 | 44.214 | **9.02x** |
| Q73 | 0.041 | 0.494 | **12.15x** | 0.345 | 51.733 | **150.15x** |
| Q74 | 0.328 | 9.461 | **28.87x** | 3.569 | 232.014 | **65.01x** |
| Q75 | 0.311 | 2.991 | **9.63x** | 5.268 | 38.539 | **7.32x** |
| Q76 | 0.080 | 0.918 | **11.45x** | 1.703 | 18.054 | **10.60x** |
| Q77 | 0.045 | 0.330 | **7.34x** | 1.147 | 15.548 | **13.56x** |
| Q78 | 0.713 | 23.052 | **32.33x** | 3.805 | 286.758 | **75.37x** |
| Q79 | 0.101 | 4.035 | **39.80x** | 0.648 | 134.841 | **208.05x** |
| Q80 | 0.123 | 0.541 | **4.39x** | 0.772 | 10.389 | **13.45x** |
| Q81 | 0.045 | 0.173 | **3.82x** | 0.309 | 15.890 | **51.38x** |
| Q82 | 0.030 | 0.022 | 0.72x | 0.098 | 2.304 | **23.57x** |
| Q83 | 0.077 | 0.040 | 0.52x | 0.581 | 0.966 | **1.66x** |
| Q84 | 0.045 | 0.012 | 0.27x | 0.093 | 0.195 | **2.10x** |
| Q85 | 0.106 | 0.191 | **1.80x** | 0.446 | 5.693 | **12.77x** |
| Q86 | 0.037 | 0.658 | **17.56x** | 0.270 | 19.144 | **70.87x** |
| Q87 | 0.255 | 2.874 | **11.28x** | 2.484 | 110.943 | **44.67x** |
| Q88 | 0.132 | 1.780 | **13.48x** | 2.638 | 156.234 | **59.22x** |
| Q89 | 0.089 | 0.799 | **8.97x** | 0.945 | 115.326 | **122.03x** |
| Q90 | 0.077 | 1.524 | **19.81x** | 0.807 | 18.794 | **23.29x** |
| Q91 | 0.061 | 0.018 | 0.29x | 0.165 | 2.172 | **13.18x** |
| Q92 | 0.017 | 0.014 | 0.82x | 0.128 | 0.144 | **1.13x** |
| Q93 | 0.034 | 0.046 | **1.37x** | 0.724 | 1.082 | **1.49x** |
| Q94 | 0.033 | 0.436 | **13.35x** | 0.461 | 7.117 | **15.42x** |
| Q95 | 0.042 | 4.731 | **113.55x** | 0.245 | 155.491 | **633.86x** |
| Q96 | 0.031 | 0.122 | **3.90x** | 0.906 | 20.153 | **22.24x** |
| Q97 | 0.196 | Error | — | 2.514 | Error | — |
| Q98 | 0.065 | 0.301 | **4.62x** | 0.369 | 3.789 | **10.26x** |
| Q99 | 0.043 | 1.883 | **44.21x** | 0.288 | 77.908 | **270.34x** |

</details>

## Test conditions

- Both engines ran sequentially on one 16-vCPU Intel Xeon Platinum 8369B host
  with Ubuntu 24.04 x86-64 and NVMe storage (ext4). Clients connected over
  loopback. MyDB used the Linux x86-64 binary from the
  [v1.0.7 release](https://github.com/yzsind/mydb/releases/tag/v1.0.7).
- Each test instance had a 10 GiB cgroup memory limit and no swap. MyDB used
  an 8 GiB memory target and MySQL an 8 GiB InnoDB buffer pool. Both used
  READ COMMITTED, synchronous durable commits, and disabled MySQL-format
  binlogging. MyDB analytics used automatic zone maps and a query parallel
  degree of 16.
- The sysbench and BenchmarkSQL tables use a repeat run for MyDB and the
  preceding MySQL run as the baseline. TLS was disabled on both database
  instances and benchmark clients.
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
