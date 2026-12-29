package backup

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestStreamingPathsDrainSlowOutputAfterProcessExit(t *testing.T) {
	for _, encrypted := range []bool{false, true} {
		t.Run(fmt.Sprintf("encrypted=%t", encrypted), func(t *testing.T) {
			a, _, _, _ := newAppTest(t, "full")
			a.Config.Passphrase = "unit gpg passphrase"
			ctx, cancel := context.WithTimeout(t.Context(), 12*time.Second)
			defer cancel()
			reader, writer := io.Pipe()
			defer reader.Close()
			defer writer.Close()
			done := make(chan error, 1)
			go func() {
				err := a.withRunner(nil, func(r commandRunner) error {
					return produceEncrypted(ctx, writer, r, encrypted, func(ctx context.Context, out io.Writer) error {
						return r.runInput(ctx, nil, out, "sh", "-c", "printf x")
					})
				})
				writer.CloseWithError(err)
				done <- err
			}()
			// Exceeds the former five-second WaitDelay that truncated slow streams.
			select {
			case <-time.After(6 * time.Second):
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			body, err := io.ReadAll(reader)
			if err != nil || string(body) != "x" {
				t.Fatalf("slow output was truncated: %q, %v", body, err)
			}
			if err := <-done; err != nil {
				t.Fatalf("completed process failed while draining output: %v", err)
			}
		})
	}
}

func TestToolCredentialsCannotEnterConfigBundle(t *testing.T) {
	a, _, _, _ := newAppTest(t, "full")
	dir := t.TempDir()
	t.Setenv("TMPDIR", dir)
	if err := os.WriteFile(filepath.Join(dir, "mongod.conf"), []byte("setting"), 0600); err != nil {
		t.Fatal(err)
	}
	a.Config.ConfigDir = dir
	a.Config.Passphrase = "unit gpg passphrase"
	err := a.withRunner(nil, func(r commandRunner) error {
		for _, name := range []string{"mongodump", "mongorestore", "gpg"} {
			cmd, closeFiles, err := r.command(t.Context(), name)
			if err != nil {
				return err
			}
			defer closeFiles()
			file := cmd.ExtraFiles[0]
			if _, err := os.Stat(file.Name()); !os.IsNotExist(err) {
				t.Fatalf("named credential file for %s", name)
			}
			secret, err := io.ReadAll(file)
			if err != nil || len(secret) == 0 {
				t.Fatalf("missing descriptor content for %s", name)
			}
			if name == "gpg" {
				if string(secret) != a.Config.Passphrase {
					t.Fatal("missing GPG passphrase")
				}
			} else {
				var uri string
				if json.Unmarshal([]byte(strings.TrimPrefix(string(secret), "uri: ")), &uri) != nil || uri != a.Config.URI {
					t.Fatalf("missing URI for %s", name)
				}
			}
		}
		return captureForTest(t.Context(), dir, func(name string, r io.Reader) error {
			data, err := io.ReadAll(r)
			if name != "config/mongod.conf" || string(data) != "setting" {
				t.Fatalf("unexpected config member: %q", name)
			}
			return err
		})
	})
	if err != nil {
		t.Fatal(err)
	}
}

func TestChildCredentialEnvironment(t *testing.T) {
	t.Setenv("S3_SECRET_ACCESS_KEY", "s3-only")
	t.Setenv("AWS_SESSION_TOKEN", "mongo-aws")
	t.Setenv("AWS_WEB_IDENTITY_TOKEN_FILE", "/test/token")
	for _, mechanism := range []string{"SCRAM-SHA-256", "MONGODB-AWS", "MONGODB-OIDC"} {
		a, _, _, _ := newAppTest(t, "per-database")
		a.Config.URI += "&authMechanism=" + mechanism
		err := a.withRunner(nil, func(r commandRunner) error {
			for _, name := range []string{"gpg", "mongodump", "mongorestore"} {
				cmd, closeFiles, err := r.command(t.Context(), name)
				if err != nil {
					return err
				}
				closeFiles()
				env := strings.Join(cmd.Env, "\n")
				wantAWS := name != "gpg" && mechanism == "MONGODB-AWS"
				wantTokenFile := name != "gpg" && (mechanism == "MONGODB-OIDC" || mechanism == "MONGODB-AWS")
				if strings.Contains(env, "S3_SECRET_ACCESS_KEY=") || strings.Contains(env, "AWS_SESSION_TOKEN=mongo-aws") != wantAWS ||
					strings.Contains(env, "AWS_WEB_IDENTITY_TOKEN_FILE=/test/token") != wantTokenFile {
					t.Fatalf("incorrect credential environment for %s using %s", name, mechanism)
				}
			}
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
	}
}

func TestGPGPipelineDescriptorsAndExtractConfiguration(t *testing.T) {
	a, store, _, log := newAppTest(t, "per-database")
	a.Config.Passphrase = "unit gpg passphrase"
	t.Setenv("PASSPHRASE", a.Config.Passphrase)
	t.Setenv("MONGODB_URI", a.Config.URI)
	if err := a.Backup(t.Context()); err != nil {
		t.Fatal(err)
	}
	key := store.lastUploadedKey
	if !strings.HasSuffix(key, ".zip.gpg") || len(store.objects[key]) == 0 {
		t.Fatalf("encrypted pipeline did not publish the encrypted key: %q", key)
	}
	if err := a.Restore(t.Context(), nil); err != nil {
		t.Fatal(err)
	}
	destination := filepath.Join(t.TempDir(), "recovered")
	if err := a.ExtractConfig(t.Context(), destination, nil); err != nil {
		t.Fatal(err)
	}
	content, err := os.ReadFile(filepath.Join(destination, "config", "mongod.conf"))
	if err != nil || string(content) != "replication:\n  replSetName: rs0\n" {
		t.Fatalf("configuration did not survive encrypted pipeline: %q %v", content, err)
	}
	info, err := os.Stat(filepath.Join(destination, "config", "mongod.conf"))
	if err != nil || info.Mode().Perm() != 0600 {
		t.Fatalf("extracted secret permissions are not 0600: info=%v error=%v", info, err)
	}
	calls := readAppCommandLog(t, log)
	if strings.Contains(calls, a.Config.Passphrase) || strings.Contains(calls, "unit-secret") {
		t.Fatal("credentials were exposed in child process arguments")
	}
	if strings.Count("\n"+calls, "\ngpg\n") != 3 || !strings.Contains(calls, "--passphrase-fd\n4\n") || !strings.Contains(calls, "--passphrase-fd\n3\n") {
		t.Fatalf("encryption and decryption did not pass independent secret descriptors: %s", calls)
	}
}

func TestFailedEncryptionNeverPublishesOrRunsRetention(t *testing.T) {
	a, store, _, _ := newAppTest(t, "per-database")
	a.Config.Passphrase, a.Config.KeepDays = "unit gpg passphrase", "7"
	oldKey := "unit/per-database/app/2026-08-01T00:00:00-0123456789abcdef0123456789abcdef.zip.gpg"
	store.objects[oldKey] = []byte("previous encrypted backup")
	store.modified[oldKey] = a.now().Add(-30 * 24 * time.Hour)
	t.Setenv("TEST_GPG_FAILURE", "encrypt")
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	if err := a.Backup(ctx); err == nil {
		t.Fatal("failed encryption unexpectedly succeeded")
	}
	if ctx.Err() != nil {
		t.Fatal("encryption failure hung the producer or uploader")
	}
	if len(store.objects) != 1 || string(store.objects[oldKey]) != "previous encrypted backup" || store.lists != 0 || len(store.deleted) != 0 {
		t.Fatal("failed encryption published data or pruned a successful backup")
	}
}

func TestEmptyGPGOutputPreservesFixedBackup(t *testing.T) {
	a, store, _, _ := newAppTest(t, "full")
	a.Config.Passphrase, a.Config.KeepDays = "unit gpg passphrase", "1"
	a.Config.FilenameMode, a.Config.AllowUnversionedOverwrite = FilenameFixed, true
	key := a.Config.fixedKey("")
	store.objects[key] = []byte("previous encrypted backup")
	t.Setenv("TEST_GPG_FAILURE", "empty")
	if err := a.Backup(t.Context()); err == nil || !strings.Contains(err.Error(), "GPG produced empty output") {
		t.Fatalf("expected empty encryption output error, got %v", err)
	}
	if string(store.objects[key]) != "previous encrypted backup" || store.lists != 0 {
		t.Fatal("empty encryption output replaced a backup or started retention")
	}
}

func TestEarlyEncryptionFailureCancelsDumpAndReleasesLock(t *testing.T) {
	for _, producer := range []struct{ name, command string }{
		{"waiting for data", "exec sleep 30"},
		{"writing data", "exec yes archive-data"},
	} {
		t.Run(producer.name, func(t *testing.T) {
			a, store, _, log := newAppTest(t, "full")
			a.Config.Passphrase, a.Config.KeepDays = "unit gpg passphrase", "7"
			dir := filepath.Dir(log)
			t.Setenv("TEST_DUMP_STARTED", filepath.Join(dir, "dump-started"))
			for name, script := range map[string]string{
				"mongodump": `#!/bin/sh
set -eu
for arg in "$@"; do
  if [ "$arg" = --version ]; then printf 'mongodump version: 100.18.0\n'; exit 0; fi
done
: > "$TEST_DUMP_STARTED"
` + producer.command + "\n",
				"gpg": `#!/bin/sh
set -eu
while [ ! -f "$TEST_DUMP_STARTED" ]; do sleep 0.01; done
exit 23
`,
			} {
				if err := os.WriteFile(filepath.Join(dir, name), []byte(script), 0700); err != nil {
					t.Fatal(err)
				}
			}
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			err := a.Backup(ctx)
			if ctx.Err() != nil {
				t.Fatal("early GPG failure required external cancellation to stop the dump")
			}
			if err == nil || !strings.Contains(err.Error(), "gpg failed: exit status 23") {
				t.Fatalf("early GPG failure was lost: %v", err)
			}
			if len(store.objects) != 0 || store.lists != 0 || len(store.deleted) != 0 {
				t.Fatal("early GPG failure published a backup or ran retention")
			}
			lock, err := acquireLock(a.lockPath)
			if err != nil {
				t.Fatalf("failed encryption left a process holding the backup lock: %v", err)
			}
			lock.Close()
		})
	}
}

func TestFailedDecryptionNeverStartsImport(t *testing.T) {
	a, _, _, log := newAppTest(t, "per-database")
	a.Config.Passphrase = "unit gpg passphrase"
	if err := a.Backup(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(log, nil, 0600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("TEST_GPG_FAILURE", "decrypt")
	if err := a.Restore(t.Context(), nil); err == nil {
		t.Fatal("failed decryption unexpectedly succeeded")
	}
	if calls := readAppCommandLog(t, log); !strings.Contains(calls, "gpg\n") || strings.Contains(calls, "mongorestore\n") {
		t.Fatalf("import started despite failed decryption: %s", calls)
	}
}
