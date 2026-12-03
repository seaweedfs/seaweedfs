# Recovery inactivity window

`--recover-timeout` now measures inactivity during recovery and attachment,
instead of their total duration. Only newly completed work advances the clock;
a retry repeating earlier preparation cannot postpone a stalled-start report.
This changes readiness diagnostics, not ownership, lease or HEAD authority.
