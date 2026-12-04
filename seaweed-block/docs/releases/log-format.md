# v1.0.1 diagnostic log format

The v1.0.1 logging update changes standard log timestamps in `blockmaster`,
`blockvolume` and `sw-block` to UTC with microseconds, for example
`2026/11/28 22:10:05.123456`. Parsers must accept the fractional suffix and use
UTC for time windows. Structured ready JSON and command answers are unchanged.

`--log-level info|debug` defaults to `info`; place this global flag before
`ops` in `sw-block`. It configures optional diagnostic output, not authority
or safety decisions. See the [operator guide](../operator-guide.md#logs-and-verbosity).
