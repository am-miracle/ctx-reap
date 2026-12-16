Model `qwen2.5:3b` at `http://127.0.0.1:11434/v1`, 6 sessions x 1 repeats, commit `dd8b35a`. Release binary 12,708,048 bytes, 12,708,088 bytes stripped.

| Metric | Compaction off | Compaction on |
|---|---|---|
| Estimated cost (USD) | 0.3739 | 0.2864 |
| Sessions / requests | 6 / 255 | 6 / 252 |
| Input tokens (sum) | 3,270,914 | 2,309,122 |
| Input tokens (largest request) | 24,875 | 17,981 |
| Cached tokens (sum) | 3,127,871 | 2,137,352 |
| Uncached tokens (sum) | 143,043 | 171,770 |
| Cache hit ratio | 95.6% | 92.6% |
| TTFT p50 (ms) | 6538.2 | 7638.3 |
| TTFT p95 (ms) | 12090.8 | 18030.7 |
| TTFT p99 (ms) | 16024.5 | 47955.8 |
| TTFT sum (s) | 1736.8 | 2457.6 |
| Task accuracy | 50% | 67% |
| Accuracy: body | 50% | 100% |
| Accuracy: signature | 50% | 100% |
| Accuracy: log | 50% | 0% |
| Tool rounds while answering | 3 | 0 |
| Epoch advances | 0 | 6 |
| Warm-ups after advances | 0 | 0 |
| Messages with restored sources | 0 | 4 |
| Recalls answered by the proxy | 0 | 0 |
