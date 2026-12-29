package backup

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestRestoreDropReconnectsAfterAuth(t *testing.T) {
	for _, mode := range []string{"full", "per-database"} {
		for _, authFails := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/authFails=%t", mode, authFails), func(t *testing.T) {
				a, store, _, log := newAppTest(t, mode)
				if err := a.Backup(t.Context()); err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(log, nil, 0600); err != nil {
					t.Fatal(err)
				}
				a.Config.RestoreDrop = true
				if authFails {
					t.Setenv("TEST_RESTORE_FAILURE", "yes")
				}
				restore := a.Restore
				if mode == "per-database" {
					restore = a.RestoreAuth
				}
				err := restore(t.Context(), []string{strings.TrimSuffix(filepath.Base(store.lastUploadedKey), a.Config.fileType())})
				if (err != nil) != authFails {
					t.Fatalf("restore error=%v, want failure=%t", err, authFails)
				}
				calls := strings.Split(readAppCommandLog(t, log), "mongorestore\n")[1:]
				wantCalls := 2
				if authFails {
					wantCalls = 1
				}
				if len(calls) != wantCalls {
					t.Fatalf("got %d restore processes, want %d: %v", len(calls), wantCalls, calls)
				}
				for _, flag := range []string{"--drop\n", "--nsInclude=admin.system.users\n", "--nsInclude=admin.system.roles\n", "--nsInclude=admin.system.version\n"} {
					if !strings.Contains(calls[0], flag) {
						t.Fatalf("auth preparation missing %q: %s", flag, calls[0])
					}
				}
				if strings.Contains(calls[0], "--oplogReplay") {
					t.Fatal("auth preparation must not replay the oplog")
				}
				if !authFails {
					if !strings.Contains(calls[1], "--drop\n") {
						t.Fatal("restore lost drop option")
					}
					if mode == "full" && (!strings.Contains(calls[1], "--oplogReplay\n") || strings.Contains(calls[1], "--nsInclude")) {
						t.Fatalf("full restore must replay the oplog without namespace filters: %s", calls[1])
					}
					if mode == "per-database" && (!strings.Contains(calls[1], "--nsInclude=admin.*\n") || strings.Contains(calls[1], "--oplogReplay")) {
						t.Fatalf("auth restore scope: %s", calls[1])
					}
					wantInput := string(testArchive("app", "probe"))
					if mode == "per-database" {
						wantInput = string(testArchive("admin", "probe"))
					}
					input, err := os.ReadFile(os.Getenv("TEST_RESTORE_INPUT"))
					if err != nil || string(input) != wantInput {
						t.Fatalf("second restore did not receive the reopened archive: %q error=%v", input, err)
					}
				}
			})
		}
	}
}

func TestExplicitAuthenticationRestoreAndVersionSelection(t *testing.T) {
	a, store, _, log := newAppTest(t, "per-database")
	a.Config.FilenameMode = "fixed"
	a.Config.AllowUnversionedOverwrite = true
	if err := a.Backup(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(log, nil, 0600); err != nil {
		t.Fatal(err)
	}
	a.Config.RestoreDrop = true
	if err := a.RestoreAuth(t.Context(), []string{"--version-id", "older-version"}); err != nil {
		t.Fatal(err)
	}
	if store.versionID != "older-version" || store.downloadedKey != "unit/per-database/app/latest.zip" {
		t.Fatalf("restore selected wrong object/version: %q %q", store.downloadedKey, store.versionID)
	}
	calls := readAppCommandLog(t, log)
	for _, flag := range []string{"--archive\n", "--nsInclude=admin.*\n", "--drop\n", "--stopOnError\n"} {
		if !strings.Contains(calls, flag) {
			t.Fatalf("authentication restore missing %q: %s", flag, calls)
		}
	}
	if strings.Contains(calls, "--oplogReplay") || strings.Contains(calls, "--nsInclude=app.*") {
		t.Fatalf("authentication restore used data/oplog filters: %s", calls)
	}
	input, err := os.ReadFile(os.Getenv("TEST_RESTORE_INPUT"))
	if err != nil || string(input) != string(testArchive("admin", "probe")) {
		t.Fatalf("authentication restore received the wrong archive on stdin: %q error=%v", input, err)
	}
}

func TestRestoreFailureNeverStartsDatabaseImport(t *testing.T) {
	for _, failure := range []string{"download", "invalid-zip", "checksum", "mode", "selection"} {
		t.Run(failure, func(t *testing.T) {
			a, store, _, log := newAppTest(t, "per-database")
			if err := a.Backup(t.Context()); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(log, nil, 0600); err != nil {
				t.Fatal(err)
			}
			key := store.lastUploadedKey
			switch failure {
			case "download":
				store.downloadErr = errors.New("download interrupted")
			case "invalid-zip":
				store.objects[key] = []byte("not a complete ZIP archive")
			case "checksum":
				store.objects[key] = alterAppTestBundle(t, store.objects[key], "config/mongod.conf")
			case "mode":
				a.Config.BackupMode, a.Config.Database = "full", ""
				otherKey := a.Config.backupKey("", a.now())
				store.objects[otherKey] = store.objects[key]
				store.modified[otherKey] = a.now()
			case "selection":
				a.Config.Databases = []string{"app", "analytics"}
			}
			if err := a.Restore(t.Context(), nil); err == nil {
				t.Fatal("restore unexpectedly accepted incomplete or mismatched backup")
			}
			if calls := readAppCommandLog(t, log); calls != "" {
				t.Fatalf("restore started external tools before validation completed: %s", calls)
			}
		})
	}
}

func TestDestructiveRestoreChecksVersionsBeforeImport(t *testing.T) {
	for _, tc := range []struct {
		mode string
		drop bool
	}{{"full", false}, {"full", true}, {"per-database", true}} {
		a, _, _, log := newAppTest(t, tc.mode)
		if err := a.Backup(t.Context()); err != nil {
			t.Fatal(err)
		}
		a.Config.RestoreDrop, a.Config.AllowUnknownSourceVersion = tc.drop, true
		for _, dst := range []Snapshot{{ServerVersion: "8.1.0", FCV: "8.0"}, {ServerVersion: "8.0.2", FCV: "7.0"}} {
			a.targetVersions = func(context.Context, Config) (Snapshot, error) { return dst, nil }
			restore := a.Restore
			if tc.mode == "per-database" {
				restore = a.RestoreAuth
			}
			if err := restore(t.Context(), nil); err == nil || !strings.Contains(err.Error(), "version mismatch") {
				t.Fatalf("mode=%s drop=%t mismatch: %v", tc.mode, tc.drop, err)
			}
			if strings.Contains(readAppCommandLog(t, log), "mongorestore") {
				t.Fatal("import started on mismatch")
			}
		}
	}
}

func TestUnknownSourceStillRequiresTargetInspection(t *testing.T) {
	a, _, _, _ := newAppTest(t, "partial")
	a.Config.AllowUnknownSourceVersion = true
	a.targetVersions = func(context.Context, Config) (Snapshot, error) { return Snapshot{}, fmt.Errorf("target unavailable") }
	if err := a.checkRestoreVersions(t.Context(), Manifest{Mode: "partial"}); err == nil || !strings.Contains(err.Error(), "target unavailable") {
		t.Fatalf("missing target check: %v", err)
	}
}

func TestRestoreCARequiresTLSBeforeStorageAccess(t *testing.T) {
	a, store, _, _ := newAppTest(t, "per-database")
	a.Config.TLSCA = "absent"
	for _, restore := range []func(context.Context, []string) error{a.Restore, a.RestoreAuth} {
		if err := restore(t.Context(), nil); err == nil || !strings.Contains(err.Error(), "requires TLS") || store.lists != 0 {
			t.Fatalf("CA preflight: %v listings=%d", err, store.lists)
		}
	}
}

func TestRestoreNeverLogsRawToolOutput(t *testing.T) {
	a, _, _, _ := newAppTest(t, "per-database")
	if err := a.Backup(t.Context()); err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "mongorestore"), []byte("#!/bin/sh\necho private-document\necho private-document >&2\nexit 19\n"), 0700); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", dir+":"+os.Getenv("PATH"))
	var output strings.Builder
	a.Out, a.Err = &output, &output
	for _, auth := range []bool{false, true} {
		a.Config.RestoreDrop = auth
		restore, stage := a.Restore, "apply data.archive.gz"
		if auth {
			restore, stage = a.RestoreAuth, "restore users and roles"
		}
		err := restore(t.Context(), nil)
		if err == nil || !strings.Contains(err.Error(), stage+": mongorestore failed: exit status 19") || strings.Contains(output.String()+err.Error(), "private-document") {
			t.Fatalf("auth=%t: err=%v output=%s", auth, err, output.String())
		}
	}
}

func TestUnknownSourceOverrideStillChecksAvailableFields(t *testing.T) {
	a, _, _, _ := newAppTest(t, "partial")
	a.Config.AllowUnknownSourceVersion = true
	for _, m := range []Manifest{{Mode: "partial", ServerVersion: "7.0.0"}, {Mode: "partial", FCV: "7.0"}} {
		if err := a.checkRestoreVersions(t.Context(), m); err == nil || !strings.Contains(err.Error(), "version mismatch") {
			t.Fatalf("skipped available source field: %v", err)
		}
	}
}
