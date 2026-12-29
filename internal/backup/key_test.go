package backup

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"testing"
	"time"
)

func TestBackupFilenamePolicy(t *testing.T) {
	for _, tc := range []struct {
		name, mode                string
		enabled, allow, wantFixed bool
		checkErr                  error
		wantWarning               string
	}{
		{"enabled", "fixed", true, false, false, nil, "permission is disabled"},
		{"enabled with override", "fixed", true, true, true, nil, ""},
		{"disabled", "fixed", false, false, false, nil, "permission is disabled"},
		{"disabled with override", "fixed", false, true, true, nil, "not Enabled"},
		{"denied", "fixed", false, false, false, errors.New("AccessDenied"), "permission is disabled"},
		{"network error with override", "fixed", false, true, true, errors.New("connection reset"), "connection reset"},
		{"timestamp", "timestamp", true, false, false, nil, ""},
		{"timestamp with override", "timestamp", true, true, false, nil, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			a, store, _, _ := newAppTest(t, "full")
			var output, warnings bytes.Buffer
			a.Out, a.Err = &output, &warnings
			a.Config.FilenameMode, a.Config.AllowUnversionedOverwrite = tc.mode, tc.allow
			store.versions, store.versionErr = tc.enabled, tc.checkErr
			fixed := a.Config.fixedKey("")
			store.objects[fixed] = []byte("previous backup")
			if err := a.Backup(t.Context()); err != nil {
				t.Fatal(err)
			}
			wantChecks := 0
			if tc.mode == "fixed" && tc.allow {
				wantChecks = 1
			}
			key := store.lastUploadedKey
			if store.versionChecks != wantChecks || store.uploads != 1 || store.allowOverwrite != tc.wantFixed {
				t.Fatalf("checks=%d uploads=%d overwrite=%v", store.versionChecks, store.uploads, store.allowOverwrite)
			}
			if tc.wantFixed {
				if key != fixed || string(store.objects[fixed]) == "previous backup" {
					t.Fatalf("expected fixed key %q to be updated, uploaded %q", fixed, key)
				}
			} else if _, ok := a.Config.generationFromKey("", key); !ok || string(store.objects[fixed]) != "previous backup" {
				t.Fatalf("expected a new generation alongside the previous fixed backup, uploaded %q", key)
			}
			if !strings.Contains(output.String(), fmt.Sprintf("Backup complete: full replica set (key: %q)", key)) {
				t.Fatalf("success log omitted uploaded key: %s", &output)
			}
			if tc.wantWarning == "" {
				if warnings.Len() != 0 {
					t.Fatalf("unexpected warning: %s", &warnings)
				}
			} else {
				action := "Using timestamp filenames"
				if tc.wantFixed {
					action = "BACKUP_ALLOW_UNVERSIONED_OVERWRITE=true"
				}
				for _, want := range []string{tc.wantWarning, action} {
					if !strings.Contains(warnings.String(), want) {
						t.Fatalf("warning missing %q: %s", want, &warnings)
					}
				}
			}
		})
	}
}

func TestProtectedFixedRestoresLoggedGenerationAcrossVersioningChanges(t *testing.T) {
	a, store, source, _ := newAppTest(t, "per-database")
	var output bytes.Buffer
	a.Out = &output
	a.Config.FilenameMode = "fixed"
	a.Config.Passphrase = "unit gpg passphrase"
	a.Config.Database = ""
	a.Config.Databases = []string{"app", "analytics"}
	store.versions = false
	a.newSource = func(context.Context, Config) (Source, error) {
		if store.versionChecks != 0 {
			t.Fatalf("versioning checks before MongoDB access: %d", store.versionChecks)
		}
		return source, nil
	}
	if err := a.Backup(t.Context()); err != nil {
		t.Fatal(err)
	}
	if len(store.objects) != 2 || store.versionChecks != 0 {
		t.Fatalf("objects=%d versioning checks=%d", len(store.objects), store.versionChecks)
	}
	for _, db := range a.Config.Databases {
		restore := *a
		restore.Config.Database, restore.Config.Databases = db, nil
		prefix := fmt.Sprintf("To restore %q using your existing restore setup, set BACKUP_FILENAME_MODE=timestamp and run mongodb-backup-s3 restore ", db)
		_, tail, ok := strings.Cut(output.String(), prefix)
		generation, _, _ := strings.Cut(tail, "\n")
		if !ok || !validGeneration(generation) {
			t.Fatalf("missing restore hint with a valid generation for %q: %s", db, &output)
		}
		restore.Config.FilenameMode = "timestamp"
		if err := restore.Restore(t.Context(), []string{generation}); err != nil {
			t.Fatal(err)
		}
		if want := a.Config.timestampPrefix(db) + generation + ".zip.gpg"; store.downloadedKey != want {
			t.Fatalf("downloaded %q, want %q", store.downloadedKey, want)
		}
	}
	store.versions = true
	a.newSource = func(context.Context, Config) (Source, error) { return source, nil }
	if err := a.Backup(t.Context()); err != nil {
		t.Fatal(err)
	}
	if store.versionChecks != 0 || len(store.objects) != 4 {
		t.Fatalf("second run: checks=%d objects=%d", store.versionChecks, len(store.objects))
	}
	for _, db := range a.Config.Databases {
		if len(store.objects[a.Config.fixedKey(db)]) != 0 {
			t.Fatalf("second run overwrote fixed key for %q", db)
		}
	}
}

func TestFallbackUploadFailure(t *testing.T) {
	a, store, _, _ := newAppTest(t, "full")
	var output bytes.Buffer
	a.Out = &output
	a.Config.FilenameMode = "fixed"
	store.versions = false
	store.uploadErr = errors.New("upload failed")
	if err := a.Backup(t.Context()); !errors.Is(err, store.uploadErr) {
		t.Fatalf("expected upload failure, got %v", err)
	}
	if store.uploads != 1 || len(store.objects) != 0 || strings.Contains(output.String(), "Backup complete") || strings.Contains(output.String(), "mongodb-backup-s3 restore") {
		t.Fatalf("failed upload reported as saved: %s", &output)
	}
}

func TestSameSecondGenerationsRemainIndependentlyRestorable(t *testing.T) {
	a, store, _, log := newAppTest(t, "full")
	var keys []string
	for range 2 {
		if err := a.Backup(t.Context()); err != nil {
			t.Fatal(err)
		}
		keys = append(keys, store.lastUploadedKey)
		if store.allowOverwrite {
			t.Fatal("generation uploads permit overwriting")
		}
	}
	if keys[0] == keys[1] || len(store.objects) != 2 {
		t.Fatal("same-second backups collided")
	}
	for _, key := range keys {
		generation := strings.TrimSuffix(filepath.Base(key), a.Config.fileType())
		if err := a.Restore(t.Context(), []string{generation}); err != nil {
			t.Fatal(err)
		}
		if store.downloadedKey != key {
			t.Fatalf("wrong generation: %s", store.downloadedKey)
		}
	}
	// Make the lexically smaller random ID newer in S3: random IDs must not
	// determine latest-backup selection when LastModified distinguishes them.
	sort.Strings(keys)
	store.modified[keys[0]] = a.now().Add(time.Second)
	if err := a.Restore(t.Context(), nil); err != nil {
		t.Fatal(err)
	}
	if store.downloadedKey != keys[0] {
		t.Fatal("latest lookup sorted random IDs instead of LastModified")
	}
	store.modified[keys[1]] = store.modified[keys[0]]
	if err := os.WriteFile(log, nil, 0600); err != nil {
		t.Fatal(err)
	}
	if err := a.Restore(t.Context(), nil); err == nil || !strings.Contains(err.Error(), "specify an explicit generation") {
		t.Fatalf("indistinguishable generations were not rejected: %v", err)
	}
	if strings.Contains(readAppCommandLog(t, log), "mongorestore") {
		t.Fatal("ambiguous selection started an import")
	}
	store.modified[keys[1]] = time.Time{}
	if err := a.Restore(t.Context(), nil); err == nil {
		t.Fatal("missing LastModified accepted")
	}
	if err := a.Restore(t.Context(), []string{"2026-09-13T03:00:00"}); err == nil {
		t.Fatal("legacy timestamp argument accepted")
	}
}

func TestModeScopeAndRetentionMatching(t *testing.T) {
	stamp := time.Date(2026, 9, 13, 3, 0, 0, 0, time.UTC)
	full := Config{BackupMode: "full", Prefix: "backups/", FilenameMode: "timestamp"}
	db := full
	db.BackupMode = "per-database"
	if !strings.HasPrefix(full.backupKey("", stamp), "backups/full/2026-09-13T03:00:00-") || !strings.HasPrefix(db.backupKey("a%b", stamp), "backups/per-database/a%25b/2026-09-13T03:00:00-") {
		t.Fatal("incorrect scoped layout")
	}
	for _, key := range []string{db.backupKey("app", stamp), full.fixedKey(""), "backups/full/sub/2026-09-13T03:00:00.zip", "backups/full/notes.zip", "backups/full/2026-09-13T03:00:00.zip.bak"} {
		if _, ok := full.generationFromKey("", key); ok {
			t.Fatalf("unsafe retention match %s", key)
		}
	}
	if _, ok := full.generationFromKey("", full.backupKey("", stamp)); !ok {
		t.Fatal("timestamp not matched")
	}
}

func TestMixedEncryptionRestoreAndRetention(t *testing.T) {
	const passphrase = "unit gpg passphrase"
	for _, tc := range []struct{ name, old, current string }{
		{"enable encryption", "", passphrase},
		{"disable encryption", passphrase, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			a, store, _, _ := newAppTest(t, "full")
			a.Config.Passphrase = tc.old
			if err := a.Backup(t.Context()); err != nil {
				t.Fatal(err)
			}
			old := store.lastUploadedKey
			now := a.now()
			store.modified[old] = now.Add(-72 * time.Hour)
			a.Config.Passphrase = tc.current
			if err := a.Backup(t.Context()); err != nil {
				t.Fatal(err)
			}
			current := store.lastUploadedKey

			// The latest compatible backup may be older than the newest object.
			a.Config.Passphrase = tc.old
			if err := a.Restore(t.Context(), nil); err != nil || store.downloadedKey != old {
				t.Fatalf("expected %q, downloaded %q, err=%v", old, store.downloadedKey, err)
			}
			a.Config.Passphrase = tc.current
			if err := a.removeOldBackups(t.Context(), "", current, now, now, 1); err != nil {
				t.Fatal(err)
			}
			if len(store.deleted) != 1 || store.deleted[0] != old {
				t.Fatalf("expected retention to delete only %q, deleted %v", old, store.deleted)
			}
		})
	}
}

func TestGenerationValidation(t *testing.T) {
	const id = "-0123456789abcdef0123456789abcdef"
	for _, name := range []string{"2026-02-30T03:00:00" + id, "2026-09-13T25:00:00" + id, "2026-09-13T03:00:00", "2026-09-13T03:00:00" + id + ".zip", "../2026-09-13T03:00:00" + id} {
		if validGeneration(name) {
			t.Fatalf("invalid generation accepted: %q", name)
		}
	}
	if !validGeneration("2026-09-13T03:00:00" + id) {
		t.Fatal("valid generation rejected")
	}
}
