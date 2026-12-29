package backup

import (
	"bytes"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"io"
	"os"
	"strings"
	"testing"
	"testing/iotest"
)

func TestArchiveCopyPreservesCompressedBytes(t *testing.T) {
	// Append another gzip member beyond the prelude reader's buffer.
	var input, output bytes.Buffer
	input.Write(testArchive("app", "empty"))
	z, err := gzip.NewWriterLevel(&input, gzip.NoCompression)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := z.Write(bytes.Repeat([]byte("payload"), 1<<15)); err != nil {
		t.Fatal(err)
	}
	if err := z.Close(); err != nil {
		t.Fatal(err)
	}
	if err := copyArchive(&output, iotest.HalfReader(bytes.NewReader(input.Bytes())), "app"); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(input.Bytes(), output.Bytes()) {
		t.Fatal("reading the archive prelude changed the compressed stream")
	}
}

func TestRejectMalformedArchivePrelude(t *testing.T) {
	for _, size := range []uint32{0, 4, 5, maxArchiveDocument + 1, endOfMetadata} {
		var buf bytes.Buffer
		z := gzip.NewWriter(&buf)
		if err := binary.Write(z, binary.LittleEndian, []uint32{archiveMagic, size}); err != nil {
			t.Fatal(err)
		}
		if err := z.Close(); err != nil {
			t.Fatal(err)
		}
		if err := copyArchive(io.Discard, &buf, "app"); err == nil {
			t.Fatalf("accepted invalid or truncated record with length %d", size)
		}
	}
}

func TestRejectDumpWithoutExpectedCollection(t *testing.T) {
	for _, tc := range []struct{ mode, failure string }{
		{"per-database", "header-data"}, {"per-database", "header-auth"},
		{"per-database", "wrong-db"}, {"partial", "header-data"},
		{"full", "header-data"},
	} {
		t.Run(tc.mode+"/"+tc.failure, func(t *testing.T) {
			a, store, source, _ := newAppTest(t, tc.mode)
			a.Config.FilenameMode, a.Config.AllowUnversionedOverwrite = FilenameFixed, true
			a.Config.KeepDays = "1"
			key := a.Config.fixedKey(a.Config.Database)
			if tc.mode == "partial" {
				key = a.Config.fixedKey("app")
				a.Config.BackupMode = ModeFull
				a.newSource = func(context.Context, Config) (Source, error) {
					return inventorySource{source, func(authorized bool) ([]string, error) {
						if !authorized {
							return nil, errUnauthorized
						}
						return []string{"app"}, nil
					}}, nil
				}
			}
			store.objects[key] = []byte("previous")
			t.Setenv("TEST_DUMP_FAILURE", tc.failure)
			err := a.Backup(t.Context())
			if err == nil || !strings.Contains(err.Error(), "collection") || string(store.objects[key]) != "previous" || store.lists != 0 {
				t.Fatalf("expected rejection before publication, err=%v, saved bytes=%d, listings=%d", err, len(store.objects[key]), store.lists)
			}
		})
	}
}

func TestRejectHeaderOnlyBundleBeforeImport(t *testing.T) {
	for _, name := range []string{dataArchive, authArchive} {
		t.Run(name, func(t *testing.T) {
			a, store, _, log := newAppTest(t, "per-database")
			file := fixtureBundle(t, ModePerDatabase, func(m *Manifest, contents map[string][]byte) {
				data := testArchive("app", "")
				contents[name] = data
				m.Files[name] = FileRecord{Size: int64(len(data)), SHA256: fmt.Sprintf("%x", sha256.Sum256(data))}
			})
			key := a.Config.backupKey("app", a.now())
			contents, err := os.ReadFile(file)
			if err != nil {
				t.Fatal(err)
			}
			store.objects[key], store.modified[key] = contents, a.now()
			if err := a.Restore(t.Context(), nil); err == nil || !strings.Contains(err.Error(), "collection") || readAppCommandLog(t, log) != "" {
				t.Fatalf("header-only bundle reached restore: %v", err)
			}
		})
	}
}
