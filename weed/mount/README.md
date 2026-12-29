Concurrent writers to one file from different mounts require `-dlm`; without it, a conflicting write fails with EIO and the file may refuse further appends until reopened after the cache drops.

Two programs of one user that open the same new name with `O_TRUNC` do not conflict: each one's content replaces what the other has stored by then, and the one that closes last keeps the name.
