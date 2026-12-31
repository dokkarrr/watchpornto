# watchpornto — High-Speed Adaptive Video Downloader

Standalone test project for maximizing GitHub Actions download throughput on `watchporn.to` MP4 streams without triggering HTTP 429/503 blocks.

## How It Maximizes Speed
1. **Single Redirect Resolution:** Extracts the best KVS quality (`1080p` / `720p`) and resolves `watchporn.to/get_file/...` → direct CDN (`srvXX.zload.cc`) once via a 1-byte `Range` probe.
2. **Live Concurrency Auto-Tuner:** Tests escalating parallel `Range` connections (`2 → 4 → 6 → 8 → 12 → 16`) with small 256 KiB slices and locks onto the exact maximum zero-429/503 concurrency supported by the CDN from the GitHub runner.
3. **Zero-Copy Parallel Chunk Streaming (`os.pwrite`):** Streams large 16 MiB chunks (with smaller 4 MiB tail chunks so all workers finish together) directly to pre-allocated file offsets with `TCP_NODELAY` and 4 MiB socket receive buffers.
4. **AIMD Backoff & Auto Token Refresh:** Smoothly eases concurrency if HTTP `429`/`503` appears and refreshes expired CDN tokens (`403`/`410`) without losing downloaded bytes.

## Local Usage
```bash
pip install -r requirements.txt
python fast_watchporn_downloader.py --verify-ffprobe
```
