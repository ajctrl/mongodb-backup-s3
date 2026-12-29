package backup

import (
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"sort"
	"strings"
	"testing"
)

func TestDatabaseDiscoveryAndSelection(t *testing.T) {
	a, store, _, log := newAppTest(t, "per-database")
	a.Config.Database, a.Config.BackupAll, a.Config.Exclude = "", "true", []string{"excluded"}
	if err := a.Backup(t.Context()); err != nil {
		t.Fatal(err)
	}
	keys := make([]string, 0, len(store.objects))
	for key := range store.objects {
		keys = append(keys, strings.TrimSuffix(key, filepath.Base(key)))
	}
	sort.Strings(keys)
	want := []string{"unit/per-database/analytics/", "unit/per-database/app/"}
	if !reflect.DeepEqual(keys, want) {
		t.Fatalf("discovery selected %v, want %v", keys, want)
	}
	if calls := readAppCommandLog(t, log); strings.Contains(calls, "--db=excluded") || strings.Contains(calls, "--db=local") || strings.Contains(calls, "--db=config") {
		t.Fatalf("excluded/internal database captured as ordinary data: %s", calls)
	}
}

func TestMissingExplicitDatabaseFailsBeforeAnyUpload(t *testing.T) {
	for _, selection := range []string{"missing", "app,missing"} {
		t.Run(selection, func(t *testing.T) {
			a, store, source, log := newAppTest(t, "per-database")
			if strings.Contains(selection, ",") {
				a.Config.Database, a.Config.Databases = "", []string{"app", "missing"}
			} else {
				a.Config.Database = selection
			}
			err := a.Backup(t.Context())
			if err == nil || !strings.Contains(err.Error(), "does not exist") {
				t.Fatalf("missing database did not fail clearly: %v", err)
			}
			if store.uploads != 0 || len(store.objects) != 0 || source.inspections != 0 {
				t.Fatalf("missing database still initiated a backup: uploads=%d objects=%d inspections=%d", store.uploads, len(store.objects), source.inspections)
			}
			if calls := readAppCommandLog(t, log); calls != "" {
				t.Fatalf("database validation unexpectedly launched dump tools: %s", calls)
			}
			if !source.closed {
				t.Fatal("missing database error did not release source connection")
			}
		})
	}
}

func TestDatabaseListJSON(t *testing.T) {
	for _, variable := range []string{"MONGODB_DATABASES", "MONGODB_DATABASES_EXCLUDE"} {
		for _, tc := range []struct {
			value   string
			want    []string
			invalid bool
		}{
			{"", nil, false},
			{`[]`, nil, false},
			{" \n [\"private,archive\",\"app\"] \t", []string{"private,archive", "app"}, false},
			{`["app","app"]`, []string{"app", "app"}, false},
			{`app,archive`, nil, true},
			{`"app"`, nil, true},
			{`null`, nil, true},
			{`{}`, nil, true},
			{`[null]`, nil, true},
			{`[1]`, nil, true},
			{`["app",""]`, nil, true},
			{`[" app"]`, nil, true},
			{`["app",]`, nil, true},
			{`["app"] []`, nil, true},
			{"[\"bad\xff\"]", nil, true},
		} {
			t.Run(variable+"/"+tc.value, func(t *testing.T) {
				values := map[string]string{"S3_BUCKET": "bucket", variable: tc.value}
				c, err := loadConfig(func(k string) (string, bool) { v, ok := values[k]; return v, ok })
				if tc.invalid {
					if err == nil || !strings.Contains(err.Error(), variable) {
						t.Fatalf("expected error naming %s, got %v", variable, err)
					}
					return
				}
				if err != nil {
					t.Fatal(err)
				}
				got := c.Databases
				if variable == "MONGODB_DATABASES_EXCLUDE" {
					got = c.Exclude
				}
				if !slices.Equal(got, tc.want) {
					t.Fatalf("got %q, want %q", got, tc.want)
				}
			})
		}
	}
}

func TestLinuxDatabaseNames(t *testing.T) {
	for _, name := range []string{"legacy:db", "star*db", "angle<db>", "pipe|db", "question?db", "日本語", strings.Repeat("a", 63)} {
		if err := validateDatabases([]string{name}); err != nil {
			t.Fatalf("valid Linux name %q rejected: %v", name, err)
		}
	}
	for _, name := range []string{"", "a/b", `a\b`, "a.b", `a"b`, "a$b", "a b", "a\x00b", "bad\xff", strings.Repeat("a", 64)} {
		if err := validateDatabases([]string{name}); err == nil {
			t.Fatalf("invalid MongoDB name %q accepted", name)
		}
	}
}

func TestDatabaseListUnicodeEscapes(t *testing.T) {
	for _, s := range []string{`["\ud800"]`, `["\udc00"]`, `["\ud800\u000a"]`, `["\ud800","\udc00"]`} {
		if _, err := parseDatabaseList(s); err == nil {
			t.Errorf("accepted lone surrogate: %s", s)
		}
	}
	for _, s := range []string{`["\ufffd"]`, `["�"]`, `["\ud83d\ude00"]`} {
		got, err := parseDatabaseList(s)
		if err != nil || len(got) != 1 || (got[0] != "�" && got[0] != "😀") {
			t.Fatalf("%s: %q, %v", s, got, err)
		}
	}
}

func TestLinuxDatabaseDiscoveryExclusionAndRestoreScope(t *testing.T) {
	a, store, source, log := newAppTest(t, "per-database")
	source.names = []string{"admin", "app", "legacy:db", "literal*db", "excluded:db"}
	a.Config.Database, a.Config.BackupAll, a.Config.Exclude = "", "true", []string{"excluded:db", "admin"}
	if err := a.Backup(t.Context()); err != nil {
		t.Fatal(err)
	}
	if len(store.objects) != 3 {
		t.Fatalf("Linux names stopped discovery or exclusion failed: objects=%d", len(store.objects))
	}
	if strings.Contains(readAppCommandLog(t, log), "--db=excluded:db") {
		t.Fatal("excluded database was dumped")
	}
	a.Config.BackupAll, a.Config.Exclude = "false", nil
	for _, name := range []string{"app", "legacy:db", "literal*db"} {
		a.Config.Database = name
		if err := os.WriteFile(log, nil, 0600); err != nil {
			t.Fatal(err)
		}
		if err := a.Restore(t.Context(), nil); err != nil {
			t.Fatal(err)
		}
		pattern := name + ".*"
		if name == "literal*db" {
			pattern = `literal\*db.*`
		}
		if !strings.Contains(readAppCommandLog(t, log), "--nsInclude="+pattern+"\n") {
			t.Fatalf("restore did not limit import to literal DB name %q", name)
		}
		if !strings.Contains(store.downloadedKey, "/"+encodeComponent(name)+"/") {
			t.Fatalf("restore selected wrong DB: %s", filepath.Base(store.downloadedKey))
		}
	}
}
