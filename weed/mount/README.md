Concurrent writers to one file from different mounts require `-dlm`; without it, a conflicting write fails with EIO and the file may refuse further appends until reopened after the cache drops.

Two programs of one user that open the same new name with `O_TRUNC` and the same mode do not conflict: each one's content replaces what the other has stored by then, so the file ends up with the content that was stored last. One that wrote nothing does not replace content: its close fails with EIO.

Without `O_TRUNC`, one that has written nothing when the mount stores it, as by `touch`, goes on with the file that the other has stored by then, if that has the same user, group and mode and, when any open of the file here has `O_APPEND`, no content. One that has written fails with EIO, unless it has `O_APPEND`. The other's file is not taken, either, after a change of attributes here, for an open with `O_EXCL`, with `-writebackCache`, or if it has a second hard link, an object in remote storage, a WORM seal or S3 encryption.

Programs that open the same new name with `O_APPEND` do not conflict: what each one appends goes to the end of the file that the first of them stored. That file needs a mode that lets the user of the others write to it.
