package backup

import (
	"os"
	"path/filepath"
	"testing"
)

func TestUnicodeConfigurationFilenamesRoundTrip(t *testing.T) {
	a, _, _, _ := newAppTest(t, "full")
	names := []string{"設定.conf", "replacement-\ufffd.conf"}
	for _, name := range names {
		if err := os.WriteFile(filepath.Join(a.Config.ConfigDir, name), []byte(name), 0600); err != nil {
			t.Fatal(err)
		}
	}
	if err := a.Backup(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := a.Restore(t.Context(), nil); err != nil {
		t.Fatal(err)
	}
	destination := filepath.Join(t.TempDir(), "recovered")
	if err := a.ExtractConfig(t.Context(), destination, nil); err != nil {
		t.Fatal(err)
	}
	for _, name := range names {
		content, err := os.ReadFile(filepath.Join(destination, "config", name))
		if err != nil || string(content) != name {
			t.Fatalf("configuration filename/content did not survive backup: name=%q content=%q error=%v", name, content, err)
		}
	}
}

func TestExtractRefusesUnusableDestinationBeforeListing(t *testing.T) {
	a, store, _, _ := newAppTest(t, "full")
	dir := t.TempDir()
	destinations := []string{dir, filepath.Join(dir, "absent", "output")}
	if os.Geteuid() != 0 {
		readOnly := t.TempDir()
		if err := os.Chmod(readOnly, 0555); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { os.Chmod(readOnly, 0700) })
		destinations = append(destinations, filepath.Join(readOnly, "output"))
	}
	for _, dest := range destinations {
		if err := a.ExtractConfig(t.Context(), dest, nil); err == nil || store.lists != 0 || store.downloadedKey != "" {
			t.Fatalf("destination %q: err=%v listings=%d", dest, err, store.lists)
		}
	}
}
