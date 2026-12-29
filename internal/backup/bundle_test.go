package backup

import (
	"archive/zip"
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"io"
	"testing"
	"time"
)

func testFileRecord(data []byte) FileRecord {
	digest := sha256.Sum256(data)
	return FileRecord{Size: int64(len(data)), SHA256: hex.EncodeToString(digest[:])}
}

// Apply changes after recording the original hashes so tests can choose
// whether the modified contents still match the manifest.
func fixtureBundle(t *testing.T, mode string, modify func(*Manifest, map[string][]byte)) []byte {
	t.Helper()
	contents := map[string][]byte{
		"data.archive.gz":          testArchive("app", "probe"),
		"replica-set.json":         []byte(`{"_id":"rs0"}`),
		"config/node1/mongod.conf": []byte("replication:\n  replSetName: rs0\n"),
	}
	m := Manifest{
		FormatVersion:  1,
		Mode:           mode,
		Oplog:          mode == ModeFull,
		StartedAt:      testBackupTime().Add(-time.Minute),
		CompletedAt:    testBackupTime(),
		ServerVersion:  "8.0.0",
		FCV:            "8.0",
		ToolsVersion:   "mongodump version: 100.18.0",
		ConfigIncluded: true,
		Files:          make(map[string]FileRecord),
	}
	if mode == ModePerDatabase {
		m.Database = "app"
		contents["auth.archive.gz"] = testArchive("admin", "probe")
	}
	for name, b := range contents {
		m.Files[name] = testFileRecord(b)
	}
	if modify != nil {
		modify(&m, contents)
	}

	var buf bytes.Buffer
	z := zip.NewWriter(&buf)
	for name, b := range contents {
		w, err := z.Create(name)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := w.Write(b); err != nil {
			t.Fatal(err)
		}
	}
	w, err := z.Create("manifest.json")
	if err != nil {
		t.Fatal(err)
	}
	if err := json.NewEncoder(w).Encode(m); err != nil {
		t.Fatal(err)
	}
	if err := z.Close(); err != nil {
		t.Fatal(err)
	}
	return buf.Bytes()
}

func openTestBundle(t *testing.T, data []byte) *zip.Reader {
	t.Helper()
	z, err := zip.NewReader(bytes.NewReader(data), int64(len(data)))
	if err != nil {
		t.Fatal(err)
	}
	return z
}

// Recompute the ZIP CRC while leaving the manifest hash unchanged.
func alterAppTestBundle(t *testing.T, input []byte, member string) []byte {
	t.Helper()
	z := openTestBundle(t, input)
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

func TestBundleChecksInventoryHashesScopeBeforeUse(t *testing.T) {
	emptyArchive := func(name string) func(*Manifest, map[string][]byte) {
		return func(m *Manifest, contents map[string][]byte) {
			contents[name] = nil
			m.Files[name] = testFileRecord(nil)
		}
	}
	for _, tc := range []struct {
		name   string
		modify func(*Manifest, map[string][]byte)
	}{
		{"corruption", func(m *Manifest, c map[string][]byte) { c[dataArchive] = []byte("bad data!") }},
		{"missing config", func(m *Manifest, c map[string][]byte) { delete(c, "config/node1/mongod.conf") }},
		{"missing auth", func(m *Manifest, c map[string][]byte) { delete(c, authArchive) }},
		{"empty data", emptyArchive(dataArchive)},
		{"empty auth", emptyArchive(authArchive)},
		{"wrong mode", func(m *Manifest, c map[string][]byte) { m.Mode = "full" }},
		{"wrong db", func(m *Manifest, c map[string][]byte) { m.Database = "other" }},
		{"oplog mismatch", func(m *Manifest, c map[string][]byte) { m.Oplog = true }},
		{"path traversal", func(m *Manifest, c map[string][]byte) { c["config/../../escape"] = []byte("secret") }},
		{"unknown version", func(m *Manifest, c map[string][]byte) { m.FormatVersion = 2 }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			z := openTestBundle(t, fixtureBundle(t, ModePerDatabase, tc.modify))
			if _, err := validateBundle(t.Context(), z, Config{BackupMode: ModePerDatabase, Database: "app"}); err == nil {
				t.Fatal("invalid bundle accepted")
			}
		})
	}
}
