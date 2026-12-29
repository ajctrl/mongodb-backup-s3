package backup

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"strconv"
	"strings"

	"go.mongodb.org/mongo-driver/v2/bson"
)

// Backup takes a copy of the app so switching to timestamp keys, primary
// reads or a partial dump affects only this run.
func (run App) Backup(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	days, err := run.Config.validateBackup()
	if err != nil {
		return err
	}
	lock, err := acquireLock(run.lockPath)
	if err != nil {
		return err
	}
	defer lock.Close()

	if err := run.applyBackupPolicy(ctx); err != nil {
		return err
	}
	source, err := run.newSource(ctx, run.Config)
	if err != nil {
		return err
	}
	defer source.Close(context.Background())
	mode, databases, err := run.backupSelection(ctx, source)
	if err != nil {
		return err
	}
	run.Config.BackupMode = mode
	return run.withRunner(lock, func(r commandRunner) error {
		var version bytes.Buffer
		if err := r.run(ctx, &version, "mongodump", "--version"); err != nil {
			return err
		}
		toolsVersion := strings.TrimSpace(strings.SplitN(version.String(), "\n", 2)[0])
		if toolsVersion == "" {
			return fmt.Errorf("mongodump returned no version")
		}
		err = run.backupSelected(ctx, r, source, databases, toolsVersion, days)
		if !errors.Is(err, errFullInventoryLost) || ctx.Err() != nil {
			return err
		}
		databases, err = run.partialDatabases(ctx, source, err)
		if err != nil {
			return err
		}
		run.Config.BackupMode = ModePartial
		return run.backupSelected(ctx, r, source, databases, toolsVersion, days)
	})
}

func (a *App) applyBackupPolicy(ctx context.Context) error {
	if a.Config.FilenameMode == FilenameFixed && !a.Config.AllowUnversionedOverwrite {
		fmt.Fprintln(a.Err, "Using timestamp filenames because fixed-key overwrite permission is disabled.")
		a.Config.FilenameMode = FilenameTimestamp
	}
	if a.Config.FilenameMode == FilenameFixed {
		enabled, err := a.Store.VersioningEnabled(ctx)
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if err != nil || !enabled {
			reason := "S3 bucket versioning is not Enabled"
			if err != nil {
				reason = fmt.Sprintf("could not verify S3 bucket versioning (%q)", err.Error())
			}
			fmt.Fprintf(a.Err, "Warning: %s. BACKUP_ALLOW_UNVERSIONED_OVERWRITE=true permits overwriting the fixed key and may replace the previous backup.\n", reason)
		}
	}
	if a.Config.BackupMode == ModeFull && a.Config.ReadPreference != "primary" {
		fmt.Fprintf(a.Err, "Warning: full backup uses primary instead of read preference %q.\n", a.Config.ReadPreference)
		a.Config.ReadPreference = "primary"
	}
	return nil
}

func (a *App) backupSelected(ctx context.Context, r commandRunner, source Source, databases []string, toolsVersion string, days int) error {
	var failures []error
	var partialDatabases []string
	for _, db := range databases {
		if err := ctx.Err(); err != nil {
			return err
		}
		started := a.now().UTC()
		key, err := a.dumpSelectedDatabase(ctx, r, source, db, toolsVersion)
		if err != nil {
			fmt.Fprintf(a.Err, "Backup failed (%s): %v\n", a.label(db), err)
			failures = append(failures, err)
			continue
		}
		if a.Config.BackupMode == ModePartial {
			partialDatabases = append(partialDatabases, db)
			fmt.Fprintf(a.Out, "Partial data saved for %q (key: %q). To restore, set BACKUP_MODE=partial, MONGODB_DATABASE=%q and BACKUP_FILENAME_MODE=%s.\n", db, key, db, a.Config.FilenameMode)
		} else {
			fmt.Fprintf(a.Out, "Backup complete: %s (key: %q)\n", a.label(db), key)
		}
		if a.Config.FilenameMode == FilenameTimestamp {
			generation, _ := a.Config.generationFromKey(db, key)
			fmt.Fprintf(a.Out, "To restore %s using your existing restore setup, set BACKUP_FILENAME_MODE=timestamp and run mongodb-backup-s3 restore %s\n", a.label(db), generation)
		}
		if days > 0 {
			if err := a.removeOldBackups(ctx, db, key, started, a.now().UTC(), days); err != nil {
				failures = append(failures, err)
				fmt.Fprintf(a.Err, "Retention failed (%s): %v\n", a.label(db), err)
			}
		}
	}
	if a.Config.BackupMode == ModePartial {
		failures = append(failures, fmt.Errorf("full backup incomplete: cluster database inventory unverified; saved partial databases: %q", partialDatabases))
	}
	if len(failures) > 0 {
		return fmt.Errorf("backup run completed with failures: %w", errors.Join(failures...))
	}
	return nil
}

// Metadata and both archive streams must all use this database's member.
// A fallback to primary ends when this dump finishes.
type databaseDump struct {
	name           string
	source         Source
	runner         commandRunner
	snapshot       Snapshot
	toolsVersion   string
	readPreference string
}

func (a *App) dumpSelectedDatabase(ctx context.Context, runner commandRunner, source Source, db, toolsVersion string) (string, error) {
	cfg := a.Config
	var election bson.ObjectID
	if cfg.BackupMode == ModePerDatabase && cfg.ReadPreference != "primary" {
		member, err := source.selectMember(ctx, cfg)
		if err != nil {
			if ctx.Err() != nil {
				return "", ctx.Err()
			}
			fmt.Fprintf(a.Err, "Warning: cannot verify %s reads for %q (%v); using the primary for this database.\n", cfg.ReadPreference, db, err)
			cfg.ReadPreference = "primary"
			member, err = source.selectMember(ctx, cfg)
			if err != nil {
				return "", fmt.Errorf("verify fallback primary: %w", err)
			}
		}
		source = member.source
		defer source.Close(context.Background())
		runner = runner.withURI(member.uri)
		election = member.electionID
	}
	snapshot, err := source.Inspect(ctx, cfg.BackupMode)
	if err != nil {
		return "", err
	}
	if !election.IsZero() && election != snapshot.ElectionID {
		return "", errors.New("primary election changed before database dump")
	}
	if cfg.BackupMode == ModePartial && (snapshot.ServerVersion == "" || snapshot.FCV == "" || len(snapshot.ReplicaSet) == 0) {
		fmt.Fprintf(a.Err, "Warning: partial backup of %q has incomplete cluster metadata.\n", db)
	}
	return a.uploadDump(ctx, &databaseDump{
		name: db, source: source, runner: runner, snapshot: snapshot,
		toolsVersion: toolsVersion, readPreference: cfg.ReadPreference,
	})
}

func (a *App) label(db string) string {
	if a.Config.BackupMode == ModeFull {
		return "full replica set"
	}
	return strconv.Quote(db)
}

func (a *App) dumpArgs(d *databaseDump, auth bool) []string {
	args := append(a.connectionArgs(), "--archive", "--gzip", "--readPreference="+d.readPreference, fmt.Sprintf("--numParallelCollections=%d", a.Config.ParallelCollections))
	if auth {
		return append(args, "--db=admin")
	}
	if a.Config.BackupMode == ModeFull {
		return append(args, "--oplog")
	}
	return append(args, "--db="+d.name)
}

func (a *App) uploadDump(ctx context.Context, d *databaseDump) (string, error) {
	now := a.now().UTC()
	key := a.Config.backupKey(d.name, now)
	fmt.Fprintf(a.Out, "Creating and uploading backup: %s (key: %q)\n", a.label(d.name), key)
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	reader, writer := io.Pipe()
	defer reader.Close()
	stop := context.AfterFunc(ctx, func() { reader.CloseWithError(ctx.Err()) })
	defer stop()
	done := make(chan error, 1)
	go func() {
		produce := func(ctx context.Context, dst io.Writer) error {
			return a.writeBundle(ctx, dst, d, now)
		}
		err := produceEncrypted(ctx, writer, d.runner, a.Config.Passphrase != "", produce)
		writer.CloseWithError(err)
		done <- err
	}()
	err := a.Store.Upload(ctx, key, reader, a.Config.FilenameMode == FilenameFixed)
	if err != nil {
		cancel()
		reader.CloseWithError(err)
	}
	return key, errors.Join(err, <-done)
}
