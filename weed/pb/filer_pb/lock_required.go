package filer_pb

// ExtLockRequiredKey is the lock-required mark on an entry: its value names
// the distributed lock that every write, rename or delete of the entry must
// name, as CreateEntryRequest.lock_name with a token that holds it.
const ExtLockRequiredKey = "Seaweed-X-Lock-Required"
