package backup

import (
	"archive/zip"
	"bytes"
	"compress/gzip"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/ajctrl/mongodb-backup-s3/internal/storage"
	"go.mongodb.org/mongo-driver/v2/bson"
)

type appTestSource struct {
	names       []string
	inspections int
	failAfter   int
	closed      bool
}

func (s *appTestSource) Inspect(context.Context, string) (Snapshot, error) {
	s.inspections++
	if s.failAfter > 0 && s.inspections >= s.failAfter {
		return Snapshot{}, errors.New("metadata inspection failed")
	}
	return Snapshot{ReplicaSet: []byte(`{"_id":"rs0","members":[{"_id":0,"host":"mongo:27017"}]}`), ServerVersion: "8.0.0", FCV: "8.0"}, nil
}

func (s *appTestSource) selectMember(_ context.Context, c Config) (dumpMember, error) {
	return dumpMember{uri: c.URI, source: &appTestSource{names: s.names}}, nil
}

func (s *appTestSource) Databases(context.Context, bool, string) ([]string, error) {
	return s.names, nil
}

func (s *appTestSource) Close(context.Context) error { s.closed = true; return nil }

type appTestStore struct {
	objects         map[string][]byte
	modified        map[string]time.Time
	deleted         []string
	uploads         int
	lists           int
	versions        bool
	versionChecks   int
	versionErr      error
	lastUploadedKey string
	allowOverwrite  bool
	uploadErr       error
	downloadErr     error
	downloadedKey   string
	versionID       string
}

func (s *appTestStore) VersioningEnabled(context.Context) (bool, error) {
	s.versionChecks++
	return s.versions, s.versionErr
}

func (s *appTestStore) Upload(ctx context.Context, key string, body io.ReadCloser, allowOverwrite bool) error {
	s.uploads++
	s.lastUploadedKey, s.allowOverwrite = key, allowOverwrite
	defer body.Close()
	if s.uploadErr != nil {
		return s.uploadErr
	}
	b, err := io.ReadAll(body)
	if err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	// Model S3 multipart completion: failed streams never publish their bytes.
	if _, exists := s.objects[key]; exists && !allowOverwrite {
		return errors.New("PreconditionFailed")
	}
	s.objects[key] = b
	s.modified[key] = time.Date(2026, 9, 13, 3, 0, 0, 0, time.UTC)
	return nil
}

func (s *appTestStore) Download(_ context.Context, key, version string, dst io.WriterAt) error {
	s.downloadedKey, s.versionID = key, version
	if s.downloadErr != nil {
		_, _ = dst.WriteAt([]byte("partial download"), 0)
		return s.downloadErr
	}
	b, ok := s.objects[key]
	if !ok {
		return fmt.Errorf("missing object %s", key)
	}
	_, err := dst.WriteAt(b, 0)
	return err
}

func (s *appTestStore) Walk(_ context.Context, prefix string, visit func(storage.Object) error) error {
	s.lists++
	for key := range s.objects {
		if strings.HasPrefix(key, prefix) {
			if err := visit(storage.Object{Key: key, LastModified: s.modified[key]}); err != nil {
				return err
			}
		}
	}
	return nil
}

func (s *appTestStore) DeleteBatch(_ context.Context, keys []string) error {
	s.deleted = append(s.deleted, keys...)
	for _, key := range keys {
		delete(s.objects, key)
	}
	return nil
}

// The fake mongodump invokes this test binary to generate a gzip archive
// prelude for the actual --db argument, including non-ASCII database names.
func TestMain(m *testing.M) {
	if len(os.Args) == 4 && os.Args[1] == "emit-test-archive" {
		data := testArchive(os.Args[2], os.Args[3])
		if os.Getenv("TEST_DUMP_FAILURE") == "truncated-data" && os.Args[2] != "admin" {
			data = data[:len(data)-8] // Exit successfully without the gzip trailer.
		}
		if _, err := os.Stdout.Write(data); err != nil {
			os.Exit(1)
		}
		return
	}
	os.Exit(m.Run())
}

func testArchive(database, collection string) []byte {
	var buf bytes.Buffer
	z := gzip.NewWriter(&buf)
	write := func(doc bson.D) {
		data, err := bson.Marshal(doc)
		if err != nil {
			panic(err)
		}
		z.Write(data)
	}
	z.Write([]byte{0x6d, 0xe2, 0x99, 0x81})
	write(bson.D{{Key: "version", Value: "0.1"}})
	if collection != "" {
		write(bson.D{{Key: "db", Value: database}, {Key: "collection", Value: collection}})
	}
	binary.Write(z, binary.LittleEndian, int32(-1))
	z.Close()
	return buf.Bytes()
}

// Fake command processes exercise the actual process runner, pipes, bundle
// producer, download staging and restore sequencing without needing MongoDB.
func newAppTest(t *testing.T, mode string) (*App, *appTestStore, *appTestSource, string) {
	t.Helper()
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	t.Setenv("TEST_EXECUTABLE", exe)
	dir := t.TempDir()
	log := filepath.Join(dir, "commands")
	for name, script := range map[string]string{
		"mongodump": `#!/bin/sh
set -eu
printf 'mongodump\n' >> "$TEST_COMMAND_LOG"
printf '%s\n' "$@" >> "$TEST_COMMAND_LOG"
auth=no
db=app
collection=probe
for arg in "$@"; do
  if [ "$arg" = --version ]; then printf 'mongodump version: 100.18.0\n'; exit 0; fi
  case "$arg" in --db=*) db=${arg#--db=} ;; esac
  if [ "$arg" = --db=admin ]; then auth=yes; fi
done
if [ "$TEST_DUMP_FAILURE" = empty-data ] && [ "$auth" = no ]; then exit 0; fi
if [ "$TEST_DUMP_FAILURE" = empty-auth ] && [ "$auth" = yes ]; then exit 0; fi
if [ "$TEST_DUMP_FAILURE" = header-data ] && [ "$auth" = no ]; then collection=; fi
if [ "$TEST_DUMP_FAILURE" = header-auth ] && [ "$auth" = yes ]; then collection=; fi
if [ "$TEST_DUMP_FAILURE" = wrong-db ] && [ "$auth" = no ]; then db=other; fi
GORACE=atexit_sleep_ms=0 "$TEST_EXECUTABLE" emit-test-archive "$db" "$collection"
if [ "${TEST_DUMP_FAILURE:-}" = data ] && [ "$auth" = no ]; then exec 1>&-; exit 17; fi
if [ "${TEST_DUMP_FAILURE:-}" = auth ] && [ "$auth" = yes ]; then exec 1>&-; exit 18; fi
`,
		"mongorestore": `#!/bin/sh
set -eu
printf 'mongorestore\n' >> "$TEST_COMMAND_LOG"
printf '%s\n' "$@" >> "$TEST_COMMAND_LOG"
cat > "$TEST_RESTORE_INPUT"
if [ "${TEST_RESTORE_FAILURE:-}" = yes ]; then exit 19; fi
`,
		// This deliberately does not encrypt. It tests the real pipe, descriptor
		// and failure protocol; cryptographic round trips belong to integration.
		"gpg": `#!/bin/sh
set -eu
printf 'gpg\n' >> "$TEST_COMMAND_LOG"
printf '%s\n' "$@" >> "$TEST_COMMAND_LOG"
test "$1" = --passphrase-fd
fd="$2"
IFS= read -r secret < "/dev/fd/$fd" || :
test "$secret" = 'unit gpg passphrase'
test -z "${PASSPHRASE+x}"
test -z "${MONGODB_URI+x}"
decrypt=no
for arg in "$@"; do
  if [ "$arg" = --decrypt ]; then decrypt=yes; fi
done
if [ "$decrypt" = yes ]; then
  cat
  if [ "${TEST_GPG_FAILURE:-}" = decrypt ]; then exec 1>&-; exit 21; fi
elif [ "${TEST_GPG_FAILURE:-}" = empty ]; then
  cat >/dev/null
else
  cat
  if [ "${TEST_GPG_FAILURE:-}" = encrypt ]; then exec 1>&-; exit 20; fi
fi
`,
	} {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(script), 0700); err != nil {
			t.Fatal(err)
		}
	}
	t.Setenv("PATH", dir+string(os.PathListSeparator)+os.Getenv("PATH"))
	t.Setenv("TEST_COMMAND_LOG", log)
	t.Setenv("TEST_RESTORE_INPUT", filepath.Join(dir, "restore-input"))
	t.Setenv("TEST_DUMP_FAILURE", "")
	t.Setenv("TEST_RESTORE_FAILURE", "")
	t.Setenv("TEST_GPG_FAILURE", "")
	configDir := filepath.Join(dir, "config")
	if err := os.Mkdir(configDir, 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(configDir, "mongod.conf"), []byte("replication:\n  replSetName: rs0\n"), 0600); err != nil {
		t.Fatal(err)
	}
	c := Config{
		URI:            "mongodb://backup:unit-secret@mongo:27017/?replicaSet=rs0&authSource=admin",
		ReadPreference: "primary", ConfigDir: configDir, BackupMode: mode, BackupAll: "false",
		Prefix: "unit", FilenameMode: "timestamp", ParallelCollections: 4,
	}
	if mode == "per-database" {
		c.Database = "app"
	}
	store := &appTestStore{objects: map[string][]byte{}, modified: map[string]time.Time{}, versions: true}
	source := &appTestSource{names: []string{"admin", "app", "analytics", "config", "local", "excluded"}}
	a := New(c, store, io.Discard, io.Discard)
	a.lockPath = filepath.Join(dir, "lock")
	a.now = func() time.Time { return time.Date(2026, 9, 13, 3, 0, 0, 0, time.UTC) }
	a.newSource = func(context.Context, Config) (Source, error) { return source, nil }
	a.targetVersions = func(context.Context, Config) (Snapshot, error) {
		return Snapshot{ServerVersion: "8.0.1", FCV: "8.0"}, nil
	}
	return a, store, source, log
}

func readAppCommandLog(t *testing.T, path string) string {
	t.Helper()
	b, err := os.ReadFile(path)
	if os.IsNotExist(err) {
		return ""
	}
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

// Rebuild with a valid ZIP CRC but leave the SHA-256 manifest unchanged. This
// proves even configuration that is not imported into MongoDB is verified first.
func alterAppTestBundle(t *testing.T, input []byte, member string) []byte {
	t.Helper()
	z, err := zip.NewReader(bytes.NewReader(input), int64(len(input)))
	if err != nil {
		t.Fatal(err)
	}
	var output bytes.Buffer
	w := zip.NewWriter(&output)
	for _, file := range z.File {
		r, err := file.Open()
		if err != nil {
			t.Fatal(err)
		}
		data, err := io.ReadAll(r)
		_ = r.Close()
		if err != nil {
			t.Fatal(err)
		}
		if file.Name == member {
			data[0] ^= 1
		}
		h := &zip.FileHeader{Name: file.Name, Method: file.Method}
		h.SetMode(0600)
		dst, err := w.CreateHeader(h)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := dst.Write(data); err != nil {
			t.Fatal(err)
		}
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	return output.Bytes()
}
