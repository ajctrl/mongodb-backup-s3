package backup

import (
	"context"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"
)

func TestClockRollbackBetweenBackupStagesStopsRetention(t *testing.T) {
	for _, tc := range []struct {
		name    string
		seconds []int
	}{
		{"before dump", []int{0, -1, 60, 90}},
		{"after dump", []int{0, 1, 120, 90}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			a, store, _, _ := newAppTest(t, "full")
			a.Config.KeepDays = "1"
			start := a.now()
			old := a.Config.backupKey("", start.Add(-72*time.Hour))
			store.objects[old], store.modified[old] = []byte("previous"), start.Add(-72*time.Hour)
			a.now = func() time.Time {
				offset := tc.seconds[0]
				tc.seconds = tc.seconds[1:]
				return start.Add(time.Duration(offset) * time.Second)
			}
			err := a.Backup(t.Context())
			if err == nil || !strings.Contains(err.Error(), "clock moved backwards") {
				t.Fatalf("clock rollback went undetected: %v", err)
			}
			if store.lists != 0 || len(store.deleted) != 0 || string(store.objects[old]) != "previous" {
				t.Fatal("rollback must preserve the previous backup and skip retention")
			}
			if tc.name == "before dump" && store.uploads != 0 {
				t.Fatal("started an upload after clock rollback")
			}
			if tc.name == "after dump" && len(store.objects[store.lastUploadedKey]) == 0 {
				t.Fatal("lost the completed upload")
			}
		})
	}
}

func TestRetentionClockSkewPreservesAllBackups(t *testing.T) {
	for _, skew := range []time.Duration{-48 * time.Hour, 48 * time.Hour} {
		t.Run(skew.String(), func(t *testing.T) {
			a, store, _, _ := newAppTest(t, "full")
			serverTime := a.now()
			a.now = func() time.Time { return serverTime.Add(skew) }
			a.Config.KeepDays = "1"
			old := a.Config.backupKey("", serverTime.Add(-72*time.Hour))
			store.objects[old] = []byte("previous good backup")
			store.modified[old] = serverTime.Add(-72 * time.Hour)
			err := a.Backup(t.Context())
			if err == nil || !strings.Contains(err.Error(), "clock tolerance") {
				t.Fatalf("clock skew did not report retention failure: %v", err)
			}
			if len(store.deleted) != 0 || len(store.objects) != 2 || len(store.objects[store.lastUploadedKey]) == 0 {
				t.Fatalf("clock skew lost a backup: deleted=%v objects=%d", store.deleted, len(store.objects))
			}
		})
	}
}

func TestRetentionUsesS3TimeAndPreservesNewest(t *testing.T) {
	for _, mode := range []string{"timestamp", "fixed"} {
		t.Run(mode, func(t *testing.T) {
			a, store, _, _ := newAppTest(t, "full")
			a.Config.FilenameMode = mode
			now := a.now()
			published := a.Config.backupKey("", now)
			store.objects[published], store.modified[published] = []byte("new"), now
			// Even fixed-mode retention must preserve the newest timestamp
			// generations, including ties, although all of them have expired.
			var oldKeys []string
			for i, age := range []time.Duration{72 * time.Hour, 48 * time.Hour, 48 * time.Hour} {
				key := fmt.Sprintf("unit/full/2026-09-10T00:00:00-%032x.zip", i)
				oldKeys = append(oldKeys, key)
				store.objects[key], store.modified[key] = []byte("old"), now.Add(-age)
			}
			// A host clock four minutes ahead must not expire an S3 object
			// whose actual age is still less than the one-day retention period.
			if mode == "timestamp" {
				store.modified[oldKeys[2]] = now.Add(-24*time.Hour + time.Minute)
			}
			if err := a.removeOldBackups(t.Context(), "", published, now.Add(4*time.Minute), now.Add(4*time.Minute), 1); err != nil {
				t.Fatal(err)
			}
			if len(store.objects[published]) == 0 || len(store.objects[oldKeys[2]]) == 0 {
				t.Fatal("published, newest or unexpired generation was deleted")
			}
			wantDeleted := 2
			if mode == "fixed" {
				wantDeleted = 1
				if len(store.objects[oldKeys[1]]) == 0 {
					t.Fatal("a tie for newest timestamp generation was deleted")
				}
			}
			if len(store.deleted) != wantDeleted || len(store.objects[oldKeys[0]]) != 0 {
				t.Fatalf("expired generations not pruned: %v", store.deleted)
			}
		})
	}
}

func TestRetentionAcrossEncryptionChanges(t *testing.T) {
	for _, tc := range []struct {
		name, oldSuffix, newSuffix, passphrase string
	}{
		{"enable", ".zip", ".zip.gpg", "unit gpg passphrase"},
		{"disable", ".zip.gpg", ".zip", ""},
	} {
		for _, ageDays := range []int{6, 7, 8} {
			t.Run(fmt.Sprintf("%s/age-%dd", tc.name, ageDays), func(t *testing.T) {
				a, store, _, _ := newAppTest(t, "full")
				a.Config.KeepDays = "7"
				a.Config.Passphrase = tc.passphrase
				// Seed just one old-format generation to catch per-format newest protection.
				modified := a.now().AddDate(0, 0, -ageDays)
				old := "unit/full/" + modified.Format(timestampLayout) + "-0123456789abcdef0123456789abcdef" + tc.oldSuffix
				store.objects[old] = []byte("previous")
				store.modified[old] = modified

				if err := a.Backup(t.Context()); err != nil {
					t.Fatal(err)
				}
				if key := store.lastUploadedKey; !strings.HasSuffix(key, tc.newSuffix) || len(store.objects[key]) == 0 {
					t.Fatalf("missing new %s backup: %q", tc.newSuffix, key)
				}
				if ageDays > 7 {
					if !slices.Equal(store.deleted, []string{old}) {
						t.Fatalf("expected only %q to expire, deleted %v", old, store.deleted)
					}
				} else if len(store.deleted) != 0 || string(store.objects[old]) != "previous" {
					t.Fatalf("lost unexpired backup: deleted %v", store.deleted)
				}
			})
		}
	}
}

func TestRetentionValidatesAllMetadataBeforeDeletion(t *testing.T) {
	for _, failure := range []string{"published missing", "published time missing", "old time missing", "clock rollback"} {
		t.Run(failure, func(t *testing.T) {
			a, store, _, _ := newAppTest(t, "full")
			now := a.now()
			published, old := a.Config.backupKey("", now), a.Config.backupKey("", now.Add(-72*time.Hour))
			store.objects[published], store.modified[published] = []byte("new"), now
			store.objects[old], store.modified[old] = []byte("old"), now.Add(-72*time.Hour)
			completed := now
			switch failure {
			case "published missing":
				delete(store.objects, published)
			case "published time missing":
				store.modified[published] = time.Time{}
			case "old time missing":
				store.modified[old] = time.Time{}
			case "clock rollback":
				completed = now.Add(-time.Second)
			}
			if err := a.removeOldBackups(t.Context(), "", published, now, completed, 1); err == nil || len(store.deleted) != 0 {
				t.Fatalf("unsafe retention: err=%v deleted=%v", err, store.deleted)
			}
		})
	}
}

func TestRetentionAcceptsLongMultipartUploadInterval(t *testing.T) {
	a, store, _, _ := newAppTest(t, "full")
	started := a.now()
	published := a.Config.backupKey("", started)
	old := a.Config.backupKey("", started.Add(-72*time.Hour))
	store.objects[published], store.modified[published] = []byte("new"), started
	store.objects[old], store.modified[old] = []byte("old"), started.Add(-72*time.Hour)
	if err := a.removeOldBackups(t.Context(), "", published, started, started.Add(12*time.Hour), 1); err != nil {
		t.Fatal(err)
	}
	if len(store.deleted) != 1 || store.deleted[0] != old || len(store.objects[published]) == 0 {
		t.Fatalf("long upload retention failed: deleted=%v", store.deleted)
	}
}

type recordingDeleteStore struct {
	*appTestStore
	batches []int
}

func (s *recordingDeleteStore) DeleteBatch(ctx context.Context, keys []string) error {
	s.batches = append(s.batches, len(keys))
	return s.appTestStore.DeleteBatch(ctx, keys)
}

func TestRetentionBatchesAfterValidation(t *testing.T) {
	a, store, _, _ := newAppTest(t, "full")
	rec := &recordingDeleteStore{appTestStore: store}
	a.Store = rec
	now := a.now()
	published := a.Config.backupKey("", now)
	store.objects[published], store.modified[published] = []byte("new"), now
	for i := 0; i < 1001; i++ {
		key := fmt.Sprintf("unit/full/2026-09-01T00:00:00-%032x.zip", i)
		store.objects[key], store.modified[key] = []byte("old"), now.Add(-72*time.Hour)
	}
	if err := a.removeOldBackups(t.Context(), "", published, now, now, 1); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(rec.batches, []int{1000, 1}) || len(store.objects) != 1 {
		t.Fatalf("delete batches=%v remaining=%d", rec.batches, len(store.objects))
	}
}

func TestSuccessfulRetentionIsScopedToSelectedModeAndDatabase(t *testing.T) {
	a, store, _, _ := newAppTest(t, "per-database")
	a.Config.KeepDays = "7"
	old := "unit/per-database/app/2026-08-01T00:00:00-0123456789abcdef0123456789abcdef.zip"
	for _, key := range []string{
		old,
		"unit/per-database/analytics/2026-08-01T00:00:00-0123456789abcdef0123456789abcdef.zip",
		"unit/full/2026-08-01T00:00:00-0123456789abcdef0123456789abcdef.zip",
		"unit/per-database/app/latest.zip",
		"unit/per-database/app/unrelated.zip",
		"unit/per-database/app/2026-08-01T00:00:00.zip", // Legacy generations are not managed.
	} {
		store.objects[key] = []byte("old object")
		store.modified[key] = a.now().Add(-30 * 24 * time.Hour)
	}
	if err := a.Backup(t.Context()); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(store.deleted, []string{old}) {
		t.Fatalf("retention deleted outside the selected timestamp namespace: %v", store.deleted)
	}
}
