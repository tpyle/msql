//go:build unix

package store

// exclusiveVFS names the SQLite VFS used for the database. A node is the
// only process that ever opens its database file (the file is a cache that
// is recreated on every start), so it uses the VFS that takes one exclusive
// file lock when the file is opened and keeps the WAL index in process
// memory. All connections of the process share the database as usual, but
// transactions no longer make locking system calls.
const exclusiveVFS = "unix-excl"
