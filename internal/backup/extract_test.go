package backup

import (
	"context"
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

func TestExtractConfigPrivateAndNoOverwrite(t *testing.T) {
	z := openTestBundle(t, fixtureBundle(t, ModeFull, nil))
	if _, err := validateBundle(t.Context(), z, Config{BackupMode: ModeFull}); err != nil {
		t.Fatal(err)
	}
	dest := filepath.Join(t.TempDir(), "extracted")
	if err := extractConfiguration(t.Context(), z, t.TempDir(), dest); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(dest, "data.archive.gz")); !os.IsNotExist(err) {
		t.Fatal("data archive extracted as configuration")
	}
	file := filepath.Join(dest, "config/node1/mongod.conf")
	info, err := os.Stat(file)
	if err != nil {
		t.Fatal(err)
	}
	if info.Mode().Perm() != 0600 {
		t.Fatal("config permissions not private")
	}
	if err := extractConfiguration(t.Context(), z, t.TempDir(), dest); err == nil {
		t.Fatal("existing destination overwritten")
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := validateBundle(ctx, z, Config{BackupMode: ModeFull}); err == nil {
		t.Fatal("canceled verification accepted")
	}
}
