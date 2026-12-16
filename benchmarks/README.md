# Benchmarks

`bench.py` starts the broker as its own process and measures it from outside, through the normal
client. Run it with nothing else going on:

```
python benchmarks/bench.py            # about 15 minutes
python benchmarks/bench.py --quick    # under a minute, to see that it works
```

## Results

15 December 2026. Intel Core i5-12450H laptop (12 logical CPUs), SSD, Windows 11, Python 3.12.0. Broker and
clients ran on this one machine. Bodies are about 230 bytes of JSON. Each number is the median of 5 runs, with the
lowest and highest in brackets. One small write and fsync takes 0.63 ms on this disk.

| Publish | Producers | Messages/s | p50 ms | p99 ms |
| --- | --- | --- | --- | --- |
| `always` | 1 | 598 (551 to 637) | 1.56 | 4.06 |
| `always` | 10 | 5,864 (4,988 to 6,201) | 1.52 | 3.61 |
| `always` | 100 | 11,301 (11,276 to 11,505) | 8.52 | 14.16 |
| `batch` | 1 | 933 (919 to 943) | 1.01 | 1.72 |
| `batch` | 10 | 6,873 (6,565 to 6,952) | 1.38 | 2.42 |
| `batch` | 100 | 11,675 (11,287 to 11,912) | 8.27 | 15.83 |
| `never` | 1 | 2,906 (2,805 to 2,985) | 0.31 | 0.70 |
| `never` | 10 | 7,160 (7,064 to 7,322) | 1.37 | 2.07 |
| `never` | 100 | 11,782 (11,653 to 11,829) | 8.26 | 11.89 |
| `always`, 1 replica | 1 | 509 (462 to 528) | 1.93 | 3.06 |
| `always`, 1 replica | 10 | 3,508 (3,437 to 3,555) | 2.76 | 4.61 |
| `always`, 1 replica | 100 | 9,745 (9,466 to 9,850) | 9.85 | 17.64 |

| Deliver and ack | Consumers | Messages/s |
| --- | --- | --- |
| `always` | 1 | 731 (651 to 832) |
| `always` | 10 | 4,661 (3,663 to 5,129) |
| `batch` | 1 | 1,150 (1,099 to 1,170) |
| `batch` | 10 | 5,473 (5,439 to 5,488) |
| `never` | 1 | 2,541 (2,464 to 2,554) |
| `never` | 10 | 5,383 (5,287 to 5,549) |

| Messages in the log | Seconds to start |
| --- | --- |
| 0 | 0.24 (0.23 to 0.28) |
| 20,000 | 0.56 (0.49 to 0.61) |
| 100,000 | 1.71 (1.53 to 1.72) |

## What they show

- **Group commit works.** With `always`, one producer gets about 600 messages/s, because each message waits for an
  fsync of its own. With 100 producers it is about 11,300/s, because many messages share each fsync.
- **With many producers, safety costs little here.** `always` reaches 96% of the rate of `never`. The limit is then
  the CPU work in Python, not the disk.
- **`batch` does not match `never` with one producer.** Its messages do not wait for their own fsync, but one thread
  does all file work, so a message can queue behind an fsync that is already running.
- **A replica costs least under load**: about 15% with one producer, 40% with 10 and 14% with 100.
- **Recovery time grows with the log**: about 1.5 seconds more for 100,000 messages.

## What they do not show

- All clients share one Python process, so at the highest rates they may be the limit and not the broker.
- There is no real network, and the replica is on the same disk as the primary. Across machines a replica adds
  the network's round trip to each publish.
- Other machines and disks differ, above all in fsync time. Linux has not been measured.

## Rules

- State the machine, Python version and fsync policy next to the result.
- Run it several times and report the median, not the best run.
- Keep the laptop plugged in and unused: in one discarded run while it was in use, rates fell by half.
