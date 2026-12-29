package backup

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"
)

func TestBackupAndRestoreToolModes(t *testing.T) {
	for _, mode := range []string{"full", "per-database"} {
		t.Run(mode, func(t *testing.T) {
			a, store, source, log := newAppTest(t, mode)
			if err := a.Backup(t.Context()); err != nil {
				t.Fatal(err)
			}
			if !source.closed || source.inspections != 2 || len(store.objects) != 1 {
				t.Fatalf("backup did not complete both metadata checks: source=%+v objects=%d", source, len(store.objects))
			}
			calls := readAppCommandLog(t, log)
			for _, flag := range []string{"--archive\n", "--gzip\n", "--readPreference=primary\n", "--numParallelCollections=4\n"} {
				if !strings.Contains(calls, flag) {
					t.Fatalf("missing dump flag %q in %s", flag, calls)
				}
			}
			if strings.Contains(calls, "unit-secret") || strings.Contains(calls, a.Config.URI) {
				t.Fatal("MongoDB URI was exposed in child process arguments")
			}
			if mode == "full" {
				if !strings.Contains(calls, "--oplog\n") || strings.Contains(calls, "--db=") {
					t.Fatalf("full dump must use oplog without database filter: %s", calls)
				}
			} else if strings.Contains(calls, "--oplog") || !strings.Contains(calls, "--db=app\n") || !strings.Contains(calls, "--db=admin\n") {
				t.Fatalf("per-database backup must separately capture data and all auth without oplog: %s", calls)
			}
			if err := os.WriteFile(log, nil, 0600); err != nil {
				t.Fatal(err)
			}
			if err := a.Restore(t.Context(), []string{strings.TrimSuffix(filepath.Base(store.lastUploadedKey), a.Config.fileType())}); err != nil {
				t.Fatal(err)
			}
			calls = readAppCommandLog(t, log)
			for _, flag := range []string{"mongorestore\n", "--archive\n", "--gzip\n", "--stopOnError\n"} {
				if !strings.Contains(calls, flag) {
					t.Fatalf("missing restore flag %q in %s", flag, calls)
				}
			}
			if strings.Contains(calls, "--drop\n") {
				t.Fatal("restore unexpectedly enabled destructive drop by default")
			}
			input, err := os.ReadFile(os.Getenv("TEST_RESTORE_INPUT"))
			if err != nil || string(input) != string(testArchive("app", "probe")) {
				t.Fatalf("data restore received the wrong archive on stdin: %q error=%v", input, err)
			}
			if mode == "full" {
				if !strings.Contains(calls, "--oplogReplay\n") || strings.Contains(calls, "--nsInclude=") {
					t.Fatalf("full restore flags: %s", calls)
				}
			} else if !strings.Contains(calls, "--nsInclude=app.*\n") || strings.Contains(calls, "--oplogReplay") || strings.Contains(calls, "auth.archive.gz") {
				t.Fatalf("per-database restore must import only selected data: %s", calls)
			}
		})
	}
}

func TestBackupFallbackIsScopedToOneRun(t *testing.T) {
	a, store, _, _ := newAppTest(t, "full")
	a.Config.FilenameMode = "fixed"
	a.Config.ReadPreference = "secondary"
	original := a.Config
	normalSource := a.newSource
	a.newSource = func(context.Context, Config) (Source, error) {
		return inventorySource{&appTestSource{}, func(authorizedOnly bool) ([]string, error) {
			if !authorizedOnly {
				return nil, errUnauthorized
			}
			return []string{"app"}, nil
		}}, nil
	}
	err := a.Backup(t.Context())
	if err == nil || !strings.Contains(err.Error(), "saved partial databases") ||
		!strings.HasPrefix(store.lastUploadedKey, "unit/partial/app/") || store.allowOverwrite {
		t.Fatalf("expected a partial generation, got key=%q err=%v", store.lastUploadedKey, err)
	}
	if !reflect.DeepEqual(a.Config, original) {
		t.Fatal("partial backup changed the application configuration")
	}

	// A subsequent scheduled run can see the full inventory again.
	a.newSource = normalSource
	if err := a.Backup(t.Context()); err != nil {
		t.Fatal(err)
	}
	if !strings.HasPrefix(store.lastUploadedKey, "unit/full/") || store.allowOverwrite {
		t.Fatalf("expected a full generation on retry, got %q", store.lastUploadedKey)
	}
	if !reflect.DeepEqual(a.Config, original) {
		t.Fatal("full backup changed the application configuration")
	}
}

func TestFailedBackupNeverPublishesOrRunsRetention(t *testing.T) {
	for _, encrypted := range []bool{false, true} {
		for _, failure := range []string{"data", "auth", "empty-data", "empty-auth", "truncated-data", "metadata", "clock", "config", "config-filename", "upload"} {
			t.Run(fmt.Sprintf("%s/encrypted=%t", failure, encrypted), func(t *testing.T) {
				a, store, source, _ := newAppTest(t, "per-database")
				if encrypted {
					a.Config.Passphrase = "unit gpg passphrase"
				}
				a.Config.KeepDays = "7"
				oldKey := "unit/per-database/app/2026-08-01T00:00:00-0123456789abcdef0123456789abcdef" + a.Config.fileType()
				if strings.HasPrefix(failure, "empty-") || failure == "truncated-data" {
					a.Config.FilenameMode = "fixed"
					a.Config.AllowUnversionedOverwrite = true
					oldKey = a.Config.fixedKey("app")
				}
				store.objects[oldKey] = []byte("previous successful backup")
				store.modified[oldKey] = a.now().Add(-30 * 24 * time.Hour)
				switch failure {
				case "data", "auth", "empty-data", "empty-auth", "truncated-data":
					t.Setenv("TEST_DUMP_FAILURE", failure)
				case "metadata":
					source.failAfter = 2 // Data and authentication have already streamed.
				case "clock":
					start := a.now()
					calls := 0
					a.now = func() time.Time {
						calls++
						if calls >= 3 {
							return start.Add(-time.Second)
						}
						return start
					}
				case "config":
					a.Config.ConfigDir = filepath.Join(t.TempDir(), "missing")
				case "config-filename":
					if err := os.WriteFile(filepath.Join(a.Config.ConfigDir, "bad-\xff.conf"), []byte("configuration"), 0600); err != nil {
						t.Fatal(err)
					}
				case "upload":
					store.uploadErr = errors.New("S3 upload failed")
				}
				ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
				defer cancel()
				if err := a.Backup(ctx); err == nil {
					t.Fatal("backup unexpectedly succeeded")
				} else if strings.HasPrefix(failure, "empty-") && !strings.Contains(err.Error(), "empty MongoDB archive") {
					t.Fatalf("unexpected empty archive error: %v", err)
				} else if failure == "config-filename" && !strings.Contains(err.Error(), "unsupported backup member name") {
					t.Fatalf("unexpected filename error: %v", err)
				} else if failure == "clock" && !strings.Contains(err.Error(), "system clock moved backwards") {
					t.Fatalf("unexpected clock error: %v", err)
				}
				if ctx.Err() != nil {
					t.Fatal("failed upload/producer did not promptly cancel its counterpart")
				}
				if len(store.objects) != 1 || string(store.objects[oldKey]) != "previous successful backup" || len(store.deleted) != 0 || store.lists != 0 {
					t.Fatalf("failure published a bundle or ran retention: keys=%v deleted=%v lists=%d", reflect.ValueOf(store.objects).MapKeys(), store.deleted, store.lists)
				}
			})
		}
	}
}
