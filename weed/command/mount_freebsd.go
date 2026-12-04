package command

func checkMountPointAvailable(dir string, skipAutofs bool) bool {
	return true
}

// liveMount is only asked where a mount can be taken over, on Linux.
func liveMount(dir string, skipAutofs bool) bool {
	return false
}
