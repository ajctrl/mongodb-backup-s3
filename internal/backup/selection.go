package backup

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"unicode/utf8"
)

func (c Config) hasListOrDiscoverySelectors() bool {
	return len(c.Databases) > 0 || len(c.Exclude) > 0 || c.BackupAll == "true"
}

func (c Config) hasDatabaseSelectors() bool {
	return c.Database != "" || c.hasListOrDiscoverySelectors()
}

// An explicit list takes precedence over the single database setting.
func (c Config) explicitDatabases() []string {
	if len(c.Databases) > 0 {
		return c.Databases
	}
	if c.Database != "" {
		return []string{c.Database}
	}
	return nil
}

func (c Config) validateDatabaseSelection() error {
	names := c.explicitDatabases()
	if c.BackupAll == "true" {
		if len(names) > 0 {
			return fmt.Errorf("MONGODB_BACKUP_ALL cannot be combined with explicit databases")
		}
		for _, name := range c.Exclude {
			if err := validateDatabaseName(name); err != nil {
				return err
			}
		}
		return nil
	}
	if len(names) == 0 {
		return fmt.Errorf("set MONGODB_DATABASE, MONGODB_DATABASES or MONGODB_BACKUP_ALL=true")
	}
	if len(c.Exclude) > 0 {
		return fmt.Errorf("MONGODB_DATABASES_EXCLUDE requires MONGODB_BACKUP_ALL=true")
	}
	return validateDatabases(names)
}

func (a *App) backupSelection(ctx context.Context, source Source) (string, []string, error) {
	all, err := source.Databases(ctx, false, "")
	if a.Config.BackupMode == ModeFull {
		if err == nil {
			return ModeFull, []string{""}, validateFullInventory(all)
		}
		dbs, err := a.partialDatabases(ctx, source, err)
		return ModePartial, dbs, err
	}
	if err != nil {
		return "", nil, err
	}
	fmt.Fprintln(a.Err, "Warning: per-database backups do not provide a point-in-time snapshot while writes continue.")
	dbs, err := a.Config.selectDatabases(all)
	return a.Config.BackupMode, dbs, err
}

// mongodump excludes every name with this prefix during a full dump.
func validateFullInventory(names []string) error {
	for _, name := range names {
		if strings.HasPrefix(name, "__mdb_internal") {
			return fmt.Errorf("full backup refused: mongodump excludes database %q", name)
		}
	}
	return nil
}

var errFullInventoryLost = errors.New("cannot confirm full database inventory after dump")

func (a *App) partialDatabases(ctx context.Context, source Source, cause error) ([]string, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	fmt.Fprintf(a.Err, "Warning: full inventory unverified (%v). Attempting partial backups of visible application databases without oplog.\n", cause)
	u, err := mongoURIOptions(a.Config.URI)
	if err != nil {
		return nil, errors.Join(cause, err)
	}
	if err := u.requireDatabaseAuthSource(); err != nil {
		return nil, errors.Join(cause, err)
	}
	visible, err := source.Databases(ctx, true, "")
	if err != nil {
		return nil, fmt.Errorf("cannot list visible databases for partial backup: %w", errors.Join(cause, err))
	}
	c := a.Config
	c.BackupAll = "true"
	return c.selectDatabases(visible)
}

func (c Config) selectDatabases(all []string) ([]string, error) {
	exists := make(map[string]bool, len(all))
	for _, name := range all {
		exists[name] = true
	}
	var names []string
	if c.BackupAll == "true" {
		for _, name := range all {
			if !systemDatabase(name) {
				names = append(names, name)
			}
		}
	} else {
		names = c.explicitDatabases()
	}
	excluded := map[string]bool{}
	for _, name := range c.Exclude {
		excluded[name] = true
	}
	seen := map[string]bool{}
	var selected []string
	for _, name := range names {
		if !excluded[name] && !seen[name] {
			selected = append(selected, name)
			seen[name] = true
		}
	}
	if len(selected) == 0 {
		return nil, fmt.Errorf("no databases selected for backup")
	}
	if err := validateDatabases(selected); err != nil {
		return nil, err
	}
	// mongodump can succeed for a nonexistent database. Check every selected
	// database before publishing any bundle from this invocation.
	for _, name := range selected {
		if !exists[name] {
			return nil, fmt.Errorf("selected MongoDB database %q does not exist", name)
		}
	}
	return selected, nil
}

func parseDatabaseList(value string) ([]string, error) {
	if value == "" {
		return nil, nil
	}
	var names []string
	// Require an array, not JSON null. Do not trim individual names: whitespace
	// may be part of a Linux DB name, and separators may be literal commas.
	if !utf8.ValidString(value) || !strings.HasPrefix(strings.TrimSpace(value), "[") || json.Unmarshal([]byte(value), &names) != nil || !validSurrogates(value) {
		return nil, fmt.Errorf("must be a JSON array of database names (for example [\"app\",\"private,archive\"]); comma-separated lists are no longer supported")
	}
	for _, name := range names {
		if err := validateDatabaseName(name); err != nil {
			return nil, err
		}
	}
	return names, nil
}

// encoding/json accepts lone surrogate escapes by silently substituting U+FFFD.
// Scan the syntactically valid JSON, skipping escaped backslashes.
func validSurrogates(value string) bool {
	for i := 0; i < len(value); i++ {
		if value[i] != '\\' {
			continue
		}
		i++
		if value[i] != 'u' {
			continue
		}
		first, _ := strconv.ParseUint(value[i+1:i+5], 16, 16)
		i += 4
		if first < 0xd800 || first > 0xdfff {
			continue
		}
		if first >= 0xdc00 || len(value) < i+7 || value[i+1:i+3] != `\u` {
			return false
		}
		second, _ := strconv.ParseUint(value[i+3:i+7], 16, 16)
		if second < 0xdc00 || second > 0xdfff {
			return false
		}
		i += 6
	}
	return true
}

func systemDatabase(name string) bool { return name == "admin" || name == "local" || name == "config" }
func validateDatabases(names []string) error {
	if len(names) == 0 {
		return fmt.Errorf("no databases selected")
	}
	for _, name := range names {
		if err := validateDatabaseName(name); err != nil {
			return err
		}
		if systemDatabase(name) {
			return fmt.Errorf("internal databases require full mode; authentication is included separately in per-database bundles")
		}
	}
	return nil
}

func validateDatabaseName(name string) error {
	// This application runs on Linux; Windows-only restrictions do not apply.
	if name == "" || len(name) >= 64 || !utf8.ValidString(name) || strings.ContainsAny(name, "/\\.\"$ \x00") {
		return fmt.Errorf("invalid MongoDB database name %q", name)
	}
	return nil
}

func checkDatabase(ctx context.Context, source Source, db string, authorizedOnly bool) error {
	visible, err := source.Databases(ctx, authorizedOnly, db)
	if err != nil {
		return err
	}
	if !slices.Contains(visible, db) {
		return fmt.Errorf("database %q is no longer visible", db)
	}
	return nil
}
