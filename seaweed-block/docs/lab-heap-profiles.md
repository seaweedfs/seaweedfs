# Lab heap profiles

Only a blockvolume built with `-tags swblock_lab_bigvol` exposes
`--heap-profile-dir <existing-directory>`. Release builds reject the flag.
The default is disabled; it does not install a signal handler or write files.

On Unix, send `kill -USR2 <blockvolume-pid>` to collect one heap snapshot.
Each signal handled runs a full GC, then writes a distinct
`blockvolume-<pid>-heap-*.pprof` file with owner-only permissions. The daemon
logs the completed path or the write error. Inspect it with
`go tool pprof -top <profile-path>`. SIGUSR1 retains its separate CPU-profile
behavior. Heap collection pauses and perturbs the workload; record the sample
time in performance evidence. The handler joins on shutdown. Non-Unix lab
builds refuse a nonempty heap-profile directory at startup.
