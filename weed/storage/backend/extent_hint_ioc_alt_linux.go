//go:build linux && (mips || mipsle || mips64 || mips64le || ppc64 || ppc64le || sparc64)

package backend

// _IOR('X', 31, struct fsxattr) and _IOW('X', 32, struct fsxattr), with
// this architecture's direction bits.
const (
	fsIocFsGetXattr = 0x401c581f
	fsIocFsSetXattr = 0x801c5820
)
