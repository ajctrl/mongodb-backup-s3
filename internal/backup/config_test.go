package backup

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func testConfig(t *testing.T, values map[string]string) Config {
	t.Helper()
	c, err := loadConfig(func(k string) (string, bool) { v, ok := values[k]; return v, ok })
	if err != nil {
		t.Fatal(err)
	}
	return c
}

func TestAllowUnversionedOverwriteConfig(t *testing.T) {
	const key = "BACKUP_ALLOW_UNVERSIONED_OVERWRITE"
	values := map[string]string{"S3_BUCKET": "bucket"}
	if testConfig(t, values).AllowUnversionedOverwrite {
		t.Fatal("unversioned overwrite enabled by default")
	}
	for _, value := range []string{"true", "false"} {
		values[key] = value
		if testConfig(t, values).AllowUnversionedOverwrite != (value == "true") {
			t.Fatalf("incorrect handling of %s=%q", key, value)
		}
	}
	for _, value := range []string{"", "TRUE", "1", "yes", "false "} {
		values[key] = value
		_, err := loadConfig(func(k string) (string, bool) { v, ok := values[k]; return v, ok })
		if err == nil || !strings.Contains(err.Error(), key) {
			t.Fatalf("%s=%q: expected a configuration error, got %v", key, value, err)
		}
	}
}

func TestConfigurationSelectionContracts(t *testing.T) {
	base := map[string]string{"S3_BUCKET": "bucket", "MONGODB_URI": "mongodb://backup:secret@localhost/?replicaSet=rs0&authSource=admin"}
	for _, tc := range []struct {
		name  string
		env   map[string]string
		valid bool
	}{
		{"full default", nil, true},
		{"full selection", map[string]string{"MONGODB_DATABASE": "app"}, false},
		{"full discovery", map[string]string{"MONGODB_BACKUP_ALL": "true"}, false},
		{"per DB", map[string]string{"BACKUP_MODE": "per-database", "MONGODB_DATABASE": "app"}, true},
		{"multiple", map[string]string{"BACKUP_MODE": "per-database", "MONGODB_DATABASES": `["app","analytics"]`}, true},
		{"auto", map[string]string{"BACKUP_MODE": "per-database", "MONGODB_BACKUP_ALL": "true", "MONGODB_DATABASES_EXCLUDE": `["temp"]`}, true},
		{"empty arrays in full", map[string]string{"MONGODB_DATABASES": `[]`, "MONGODB_DATABASES_EXCLUDE": `[]`}, true},
		{"empty array with single DB", map[string]string{"BACKUP_MODE": "per-database", "MONGODB_DATABASE": "private,archive", "MONGODB_DATABASES": `[]`}, true},
		{"empty array without selector", map[string]string{"BACKUP_MODE": "per-database", "MONGODB_DATABASES": `[]`}, false},
		{"empty array with discovery", map[string]string{"BACKUP_MODE": "per-database", "MONGODB_BACKUP_ALL": "true", "MONGODB_DATABASES": `[]`}, true},
		{"no selector", map[string]string{"BACKUP_MODE": "per-database"}, false},
		{"auto conflict", map[string]string{"BACKUP_MODE": "per-database", "MONGODB_BACKUP_ALL": "true", "MONGODB_DATABASE": "app"}, false},
		{"blank list member", map[string]string{"BACKUP_MODE": "per-database", "MONGODB_DATABASES": `["app",""]`}, false},
		{"internal DB", map[string]string{"BACKUP_MODE": "per-database", "MONGODB_DATABASE": "admin"}, false},
		{"literal star DB", map[string]string{"BACKUP_MODE": "per-database", "MONGODB_DATABASE": "app*"}, true},
		{"Linux DB", map[string]string{"BACKUP_MODE": "per-database", "MONGODB_DATABASE": "legacy:db"}, true},
		{"Linux exclusions", map[string]string{"BACKUP_MODE": "per-database", "MONGODB_BACKUP_ALL": "true", "MONGODB_DATABASES_EXCLUDE": `["legacy:db","app*","admin","private,archive"]`}, true},
		{"bad keep days", map[string]string{"BACKUP_KEEP_DAYS": "-1"}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			values := map[string]string{}
			for k, v := range base {
				values[k] = v
			}
			for k, v := range tc.env {
				values[k] = v
			}
			c, err := loadConfig(func(k string) (string, bool) { v, ok := values[k]; return v, ok })
			if err == nil {
				_, err = c.validateBackup()
			}
			if (err == nil) != tc.valid {
				t.Fatalf("validation=%v valid=%v", err, tc.valid)
			}
		})
	}
}

func TestURIFileAndExtractWithoutSource(t *testing.T) {
	file := filepath.Join(t.TempDir(), "uri")
	if err := os.WriteFile(file, []byte("mongodb://host/?authSource=admin\n"), 0600); err != nil {
		t.Fatal(err)
	}
	c := testConfig(t, map[string]string{"S3_BUCKET": "b", "MONGODB_URI_FILE": file})
	if c.URI != "mongodb://host/?authSource=admin" {
		t.Fatal("URI file newline not trimmed")
	}
	_, err := loadConfig(func(k string) (string, bool) {
		v, ok := map[string]string{"S3_BUCKET": "b", "MONGODB_URI": "mongodb://host", "MONGODB_URI_FILE": file}[k]
		return v, ok
	})
	if err == nil {
		t.Fatal("conflicting URI settings accepted")
	}
	c = testConfig(t, map[string]string{"S3_BUCKET": "b"})
	if _, err := c.connectionURI(); err == nil {
		t.Fatal("backup without URI accepted")
	}
}
