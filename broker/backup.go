package broker

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"strings"
)

// Backup writes a consistent copy of the store to path, a new file, and returns how many threads
// the copy holds. It runs alongside sends: SQLite's VACUUM INTO reads one snapshot, which WAL mode
// lets writers carry on past. The copy opens with Open; restoring is putting it back in place of
// the store's file while the store is closed.
func (s *Store) Backup(ctx context.Context, path string) (threads int, err error) {
	if strings.ContainsRune(path, '?') {
		return 0, fmt.Errorf("broker: backup path %q contains '?'", path)
	}
	// VACUUM INTO writes into an existing empty file, so it can't be left to refuse one.
	if _, err := os.Lstat(path); err == nil {
		return 0, fmt.Errorf("broker: %s already exists", path)
	} else if !errors.Is(err, fs.ErrNotExist) {
		return 0, err
	}
	if _, err := s.db.ExecContext(ctx, `VACUUM INTO ?`, path); err != nil {
		return 0, fmt.Errorf("broker: backing up to %s: %w", path, err)
	}
	db, err := sql.Open("sqlite", path)
	if err != nil {
		return 0, err
	}
	defer db.Close()
	if err := db.QueryRowContext(ctx, `SELECT count(*) FROM threads`).Scan(&threads); err != nil {
		return 0, fmt.Errorf("broker: reading the backup %s: %w", path, err)
	}
	return threads, nil
}
