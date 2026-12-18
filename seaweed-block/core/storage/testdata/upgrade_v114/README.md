# A store created by v1.1.4

The files of a walstore created by the v1.1.4 release, kept sparse: each file's
size, the offsets of its non-zero 4096-byte pages, those pages (gzip), and the
SHA-256 of the whole file. Every other byte is zero.

Created with the v1.1.4 code: `CreateWALStore(path, 16, 4096)`, `Recover`,
`Write(3, 4096 bytes of 0x5c)`, `Sync`, `Close`. The upgrade test rebuilds
both files (the store and its `.chunkmap`), checks their SHA-256, and opens
them with the current build.
