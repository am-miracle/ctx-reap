Model `qwen2.5-3b-llamacpp` at `http://127.0.0.1:8081/v1`, 6 sessions x 1 repeats, commit `dd8b35a`. Release binary 12,708,048 bytes, 12,708,088 bytes stripped.

| Metric | Compaction off | Compaction on |
|---|---|---|
| Estimated cost (USD) | 0.3781 | 0.2925 |
| Sessions / requests | 6 / 256 | 6 / 254 |
| Input tokens (sum) | 3,310,306 | 2,364,854 |
| Input tokens (largest request) | 24,609 | 18,111 |
| Cached tokens (sum) | 3,166,655 | 2,191,335 |
| Uncached tokens (sum) | 143,651 | 173,519 |
| Cache hit ratio | 95.7% | 92.7% |
| TTFT p50 (ms) | 6784.2 | 15105.9 |
| TTFT p95 (ms) | 13526.8 | 26381.5 |
| TTFT p99 (ms) | 23499.6 | 100356.6 |
| TTFT sum (s) | 1896.0 | 4367.8 |
| Task accuracy | 83% | 83% |
| Accuracy: body | 100% | 50% |
| Accuracy: signature | 100% | 100% |
| Accuracy: log | 50% | 100% |
| Tool rounds while answering | 4 | 2 |
| Epoch advances | 0 | 6 |
| Warm-ups after advances | 0 | 0 |
| Messages with restored sources | 0 | 4 |
| Recalls answered by the proxy | 0 | 0 |
