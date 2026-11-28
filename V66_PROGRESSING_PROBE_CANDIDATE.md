# v66 candidate: preserve a progressing raw-source probe

Prepared November 28, 2026. Deployed with explicit approval at 16:17:31 EST
on the same date. Initial recording/playback verification passed. Candidate-stage
notes below are historical; long-term stability remains unproven.

## Reproduced defect

A second derived publish notification during an active 45-second raw-source
observation window increments failure counters, cancels the probe and can reset
the raw source even when raw packets are increasing. The regression trace seeds
an active probe at 675 packets, then reports another publication at 1483 packets.
Before this correction, that healthy-progress notification raises failures from
3 to 5 and probe failures from 1 to 2, arms a one-minute hold and requests a reset.
Fifty concurrent notifications also repeatedly alter failure state and deadlines.
Both tests failed against v65 logic before the correction.

## Correction and scope

For a duplicate publication during an active probe, if the existing raw-source
progress predicate passes, preserve the current state and its original deadline.
Do not count the duplicate as a failure, request a reset, rearm the timer, clear
failure history, or mark the derived stream ready. Emit a separately rate-limited
`preserve progressing local nest publish probe` marker.

Missing/stalled raw media retains the previous failure and backoff path. The
original probe completion still evaluates the source; subsequent failure can
still back off. Existing derived H264/SPS/PPS/keyframe readiness gates, stale-media
watchdogs, API throttling, codecs and configuration are unchanged. No global
reset suppression or timer extension was added.

The status-taking helper is a test boundary for this actual decision path; the
production wrapper still reads live source status before invoking it.

## Limitations

Raw packet progress is not proof of useful video. Preserving the original bounded
probe avoids this premature reset but cannot repair corrupt video, TURN failures,
network outages or every other recovery path. It is not a guaranteed restoration
deadline and does not prove that all observed recording gaps will disappear.
The separate active-raw escalation path can still request resets after derived
failures; that behavior must be evaluated independently.

## Verification and deployment gate

Regression coverage includes the observed packet-count sequence, concurrent
duplicates, stalled sources, unavailable sources and later probe failure after a
progressing duplicate. Existing callback-generation tests remain applicable.
Test/build results are recorded in a follow-up receipt after they complete.

Deploy only after explicit authorization, preserving the v65 binary/configuration
and verifying the installed hash, one process, fresh recordings and playback.
Ask before reverting. Judge longer-run results by finalized recording gaps, not
this marker or successful API calls alone. Never publish private camera logs.

## Completed validation receipt

- Source commit: `0ea818731d083a5757f9661c31be67242b5727e9`.
- Windows: 50 shuffled repetitions passed for internal/exec, internal/streams,
  pkg/nest, pkg/webrtc, pkg/core, pkg/tapo, pkg/tcp, internal/api and pkg/creds.
- Linux: the same nine packages passed with `-race -count=10`.
- New progressing/stalled/unavailable publication tests passed Linux
  `-race -count=100`, including concurrent duplicate notifications.
- `go vet ./internal/exec ./internal/streams` passed on Windows and Linux.
- Linux amd64 build passed (`CGO_ENABLED=0`, `-trimpath`), and `-version` ran
  successfully inside the isolated container. No Windows execution of the binary.
- Binary SHA-256:
  `cb35bf81d4c7bba17aaa414e3634ccd888b71ba69c6ecf71c0f5b74e03c7746e`.
- Linux checks used no external network, read-only source/module mounts, one CPU
  and a 2 GB memory limit. They did not connect to real cameras or alter Frigate.
- The full repository suite was not rerun or declared green; unrelated baseline
  failures documented for v65 remain outside this patch's scope.

The tests establish the bounded decision change, not a guarantee about real-world
restoration of recordings. See the deployment receipt below.

## Deployment receipt - November 28, 2026

- Installed the exact source-commit `0ea8187` binary/checksum above, after backing
  up the old binary, configuration, Compose and trusted command allowlist.
- One Frigate restart completed at 16:17:31 EST. Frigate image 0.18.3-security1,
  persistent configuration, allowlist and Docker host settings were unchanged.
- One running go2rtc process matched the published binary checksum.
- All eight cameras produced new finalized recordings, and all eight recording
  HLS playlists and segments loaded. One Nest and one non-Nest sample decoded.
- Planned restart gaps: approximately 35-41s non-Nest and 54-55s Nest. Frigate
  ran its startup database vacuum before camera processes started. Early API
  checks briefly returned HTTP 500 while the authentication/API backend was not
  yet listening; the API subsequently started and the verification passed.
- Checked startup FFmpeg crash, missing-frame, invalid-data, restricted-source
  and nginx uninitialized-variable counts were zero. Authentication remained
  enforced. The progressing-duplicate recovery case has not yet been exercised
  by a live outage; do not claim the long-gap problem is resolved.
- Published release: https://github.com/bober10113/go2rtc/releases/tag/b101-v66
