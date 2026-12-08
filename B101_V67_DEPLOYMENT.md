# v67 Deployment Record

Authorized and deployed December 8, 2026 at 00:03:09 EST. This is an actual
binary deployment, not an offline-readiness report.

Runtime source: `2faca12be862e06248eb603c423b7716ba4900a4`.
Runtime version: `1.9.14+dev.2faca12`.
Binary SHA-256:
`815c3e732b3a282f4e9673831099416e317e43eb08545d1d8ed05eb22716605b`.

The installed file and the single running process's executable both matched
the tested artifact. The Frigate 0.18.4 image, Compose, persistent configuration,
generated streams, storage, GPU access and security settings were preserved.
No HomeKit integration was enabled. Rollback binary/configuration backups were
verified before replacement. No database or recording files were replaced.

## Initial Production Acceptance

- All eight cameras resumed frames and produced fresh finalized recordings.
- HLS playlists, initialization/media segments and a decoded video frame passed
  for all eight cameras. AAC presence and audio decoding passed for all three
  Nest recordings, retaining their original video resolution.
- Each of the six raw/derived Nest stream names had exactly one producer, with
  packet and byte counts advancing during a five-second sample.
- The three derived FFmpeg publishers were each in their own process group,
  confirming the supervised RTSP publisher path is in use.
- Eight VAAPI FFmpeg decoding processes were present.
- All three Nest media-ready and H264-handoff-ready events appeared. Initial
  checked logs had no FFmpeg-crash, no-frame, unreadable-frame, invalid-data,
  stale-media, panic, OOM, disk-full or rejected-trusted-source markers.
- Fresh consumers of each already-running Nest RTSP stream joined and decoded
  a frame in 7.1-8.2 seconds without stderr/decoder errors. These were ordinary
  additional consumers, not deliberate camera/network interruption tests.
- At the follow-up about four minutes after startup, all cameras still had
  fresh recordings, with no completed post-start gaps of ten seconds or more.

The intentional restart produced roughly 31-39 second non-Nest recording gaps
and 46-47 second gaps for two Nest cameras. Another Nest camera was already
stalled before deployment; its approximately four-minute gap began before the
restart and ended shortly after startup. Its return after restart does not
establish that v67 fixed the original cause. The feeder was already working
again before deployment; v67 did not renew its cloud subscription.

One non-Nest sample produced nonfatal metadata warnings while probing; its
video decoded successfully. No long-term stability claim is made from these
initial checks. No forced stall, packet-loss injection or Wi-Fi change occurred.

## Operational Boundaries

This binary includes selected upstream released/development fixes and the
fork's Nest integration, not the full upstream 1.10.0 source/dependency tree.
NUT transport, broad xnet changes and full RTSP synchronization remain separate.
The current camera recovery timers/policies were not silently replaced by the
HomeKit test repairs. Longer camera-specific recording/log comparison remains
necessary before claiming reduced outage frequency or bounded recovery times.

Private per-camera timestamps, backup paths, logs and acceptance artifacts are
kept in the operator workspace/host, not in this sanitized source note. The
binary deployment does not imply a GitHub push; publication is separate.
