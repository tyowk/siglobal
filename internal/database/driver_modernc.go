package database

// This file is the only place that knows about the concrete SQLite driver.

import (
	"fmt"
	"net/url"
	"strings"
	"time"

	_ "modernc.org/sqlite" // registers the "sqlite" database/sql driver
)

// driverName is the database/sql driver name registered by modernc.org/sqlite.
const driverName = "sqlite"

// pathEscaper escapes characters that are special inside a SQLite file: URI.
var pathEscaper = strings.NewReplacer("%", "%25", "?", "%3F", "#", "%23", " ", "%20")

// dsn builds a connection string. Pragmas run on every new connection.
//
// The writer pool uses BEGIN IMMEDIATE (_txlock=immediate) so a write
// transaction takes the write lock up front instead of failing with
// SQLITE_BUSY when it later upgrades from a read lock.
func dsn(path string, readOnly bool, busyTimeout time.Duration) string {
	q := url.Values{}
	q.Add("_pragma", fmt.Sprintf("busy_timeout(%d)", busyTimeout.Milliseconds()))
	q.Add("_pragma", "foreign_keys(1)")
	if readOnly {
		q.Add("_pragma", "query_only(1)")
	} else {
		q.Add("_pragma", "journal_mode(WAL)")
		q.Add("_pragma", "synchronous(NORMAL)")
		q.Add("_txlock", "immediate")
	}
	return "file:" + pathEscaper.Replace(path) + "?" + q.Encode()
}
