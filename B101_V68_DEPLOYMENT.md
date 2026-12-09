# v68 viewer isolation

Deployed on 2026-12-08 at 20:12:08 EST. Frigate stayed on 0.18.4.
Source: 0cd2c2a91afb4b6bfdb6f9d10d563990fc9ef100.
Linux/amd64 executable SHA-256: d5bd0469a5fa4885308113308093279ea5476d42e34b10586364ec299d4d363e.

Only the per-consumer H.264 handoff timeout changed in production code.
Rejecting a viewer no longer sets camera-wide backoff or resets the raw
source. No new stall policy, API retry timings or upstream race fix are
included. The second integration test characterizes the existing watchdog.

Validation: set GO2RTC_TEST_FFMPEG to a libx264-capable FFmpeg executable and
run go test -count=1 -v ./internal/streams to enable both media tests. A
no-keyframe join did not interrupt the existing 48-frame recording. With an
intermittently flowing synthetic raw source, the stale publisher was detected
after 25 s; the first replacement frame decoded at 43 s (one relaunch, no
raw reset). This is not a real Google or Frigate outage simulation. Linux
scoped race checks and full repository tests passed in a network-disabled
builder; the Linux full test run did not enable the opt-in FFmpeg tests.

Backed up the prior executable and configuration; validated all 15 generated
streams in isolation. One Docker restart; SHA-256 of the running executable
matched the artifact. Image, Compose, configuration, GPU, NAS and security
settings were unchanged. All eight cameras produced fresh decodable recordings
and all three Nest recordings had decodable AAC. Seven working cameras had
32-55 s restart gaps. One Nest camera had already stalled before deployment;
its 8m47s gap crossed the restart. No FFmpeg crash or stale-media marker in
the first 73 s. Longer production recovery behavior is not established.
