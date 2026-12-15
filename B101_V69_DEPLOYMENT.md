# v69 deployment: December 15, 2026

Deployed at 14:33:00 EST, after explicit approval, configuration/executable
backups, and a consistent SQLite backup verified by quick_check. This was one
Docker restart and a binary-only update; the Frigate 0.18.4 image, effective
Compose, generated stream definitions, storage, GPU and security settings
were unchanged. No recordings or database files were replaced.

Source tag: b101-v69, commit 300ed28ed92a29f510bec70083a7fd3e8ae92c41.
Binary: 1.9.14+dev.300ed28, Linux/amd64.
SHA-256: 8958e29d7cabeae03ba89702ee93bae71a3ab9810607d0a6635a30104cb9a35c.
The single running process and the downloaded GitHub asset matched.

## Verification

- Final revision: full Linux tests, targeted vet, three shuffled targeted race
  runs, and media tests using the deployed Frigate image's FFmpeg 8 all passed.
- A six-second simulated disconnect recovered without closing the peer;
  persistent disconnect closed at 8.03 s. This injects connection-state events,
  not real ISP packet loss.
- A frozen synthetic publisher with flowing raw input was detected at 20 s;
  replacement decoded at 38.2 s, one launch and no raw reset.
- The failed-second-viewer test kept all 48 decoded recording frames intact.
- All eight cameras produced post-start recordings. Video decoding and HLS
  segments passed on all eight; AAC decoding passed on all three Nest feeds.
- Three additional Nest RTSP joins decoded in 6.48-7.42 s without warnings.
- At 14:34:59 EST all eight cameras recorded at their expected detect rates.
  No completed post-start recording gap >=10 s and none of the checked FFmpeg
  crash, no-frame, invalid-data, stale-media, panic, OOM or disk-full markers.
  Some non-Nest sample probes had the known nonfatal H264 SEI warnings.
- Planned restart gaps: approximately 25-27 s on non-Nest and 38-44 s on Nest.

## Limits and rollback

This short acceptance is not a finding that the historical long Nest outages
are solved. Later reviews must use finalized recording intervals and correlate
the exact camera and recovery logs, separating host/CT downtime.

Verified v68 executable/configuration rollback and private deployment evidence
are retained on the deployment host. Rollback restores only the prior binary
and restarts the container; do not overwrite the database or Compose for a
go2rtc-only rollback. Private host paths and per-camera evidence are not in this
public source record.

Release: https://github.com/bober10113/go2rtc/releases/tag/b101-v69
