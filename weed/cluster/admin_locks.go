package cluster

const (
	AdminShellLockName          = "shell"
	AdminServerPresenceLockName = "admin-server"
	// AdminSchedulerLockName is held by the admin server that schedules the jobs.
	// One for a single filer group appends "/<group>".
	AdminSchedulerLockName = "admin-scheduler"
)
