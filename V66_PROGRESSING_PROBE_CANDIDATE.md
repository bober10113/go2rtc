# v66 candidate: preserve a progressing raw-source probe

Prepared November 28, 2026. Not deployed. Production remains v65.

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
