//go:build !unix

package store

// exclusiveVFS is empty on platforms without an exclusive VFS; the default
// VFS is used.
const exclusiveVFS = ""
