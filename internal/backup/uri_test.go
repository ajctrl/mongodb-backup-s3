package backup

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestUnsafeRestoreWriteConcernStartsNoWork(t *testing.T) {
	for _, query := range []string{"w=0", "w=1&W=0", "w=0&w=majority"} {
		for _, command := range []string{"restore", "restore-auth"} {
			t.Run(query+"/"+command, func(t *testing.T) {
				a, store, _, log := newAppTest(t, "per-database")
				a.Config.URI += "&" + query
				var err error
				if command == "restore" {
					err = a.Restore(t.Context(), nil)
				} else {
					err = a.RestoreAuth(t.Context(), nil)
				}
				if err == nil || !strings.Contains(err.Error(), "restore requires") {
					t.Fatalf("unsafe write concern was not rejected: %v", err)
				}
				if store.lists != 0 || store.downloadedKey != "" || readAppCommandLog(t, log) != "" {
					t.Fatal("invalid write concern started S3 or external tool work")
				}
				if _, err := os.Stat(a.lockPath); !os.IsNotExist(err) {
					t.Fatalf("invalid write concern accessed the backup lock: %v", err)
				}
			})
		}
	}
}

func TestUnsupportedOperationTimeoutsStartNoWork(t *testing.T) {
	for _, key := range []string{"socketTimeoutMS", "timeoutMS"} {
		for _, command := range []string{"backup", "run", "restore", "restore-auth"} {
			t.Run(key+"/"+command, func(t *testing.T) {
				a, store, _, log := newAppTest(t, "per-database")
				a.Config.URI += "&" + key + "=1000"
				a.newSource = func(context.Context, Config) (Source, error) {
					t.Fatal("invalid timeout opened a MongoDB connection")
					return nil, errors.New("unexpected connection")
				}
				var err error
				switch command {
				case "backup":
					err = a.Backup(t.Context())
				case "run":
					a.Config.Schedule = "@every 1h"
					ctx, cancel := context.WithTimeout(t.Context(), time.Second)
					defer cancel()
					err = a.Run(ctx)
				case "restore":
					err = a.Restore(t.Context(), nil)
				case "restore-auth":
					err = a.RestoreAuth(t.Context(), nil)
				}
				if err == nil || !strings.Contains(err.Error(), "does not support") {
					t.Fatalf("unsupported operation timeout was not rejected: %v", err)
				}
				if store.uploads != 0 || store.lists != 0 || store.downloadedKey != "" || readAppCommandLog(t, log) != "" {
					t.Fatal("invalid timeout started S3 or external tool work")
				}
				if _, err := os.Stat(a.lockPath); !os.IsNotExist(err) {
					t.Fatalf("invalid timeout accessed the backup lock: %v", err)
				}
			})
		}
	}
}

func TestRestoreWriteConcern(t *testing.T) {
	for _, tc := range []struct {
		query string
		valid bool
	}{
		{"", true}, {"w=1", true}, {"w=majority", true}, {"w=customTag", true},
		{"W=2&journal=true", true}, {"w=%2B1", true},
		{"w=0", false}, {"W=00", false}, {"%77=%30", false},
		{"w=-0", false}, {"w=%2B0", false},
		{"w=0&w=1", false}, {"w=1&W=0", false}, {"w=1&%77=1", false},
	} {
		for _, fromFile := range []bool{false, true} {
			t.Run(tc.query+fmt.Sprint("/file=", fromFile), func(t *testing.T) {
				uri := "mongodb://backup:SECRET@one:27017,two:27017/?authSource=admin&" + tc.query
				values := map[string]string{"S3_BUCKET": "bucket", "MONGODB_URI": uri}
				if fromFile {
					path := filepath.Join(t.TempDir(), "uri")
					if err := os.WriteFile(path, []byte(uri+"\n"), 0600); err != nil {
						t.Fatal(err)
					}
					delete(values, "MONGODB_URI")
					values["MONGODB_URI_FILE"] = path
				}
				c := testConfig(t, values)
				if _, err := c.validateBackup(); err != nil {
					t.Fatalf("restore-only restriction affected backup: %v", err)
				}
				err := c.requireRestoreConnection()
				if (err == nil) != tc.valid {
					t.Fatalf("valid=%v, error=%v", tc.valid, err)
				}
				if err != nil && strings.Contains(err.Error(), "SECRET") {
					t.Fatal("error leaked URI credentials")
				}
			})
		}
	}
}

func TestConnectionDoesNotChangeDumpScopeOrLeakSecrets(t *testing.T) {
	for _, uri := range []string{"mongodb://u:SECRET@host/app", "mongodb://u:SECRET@host/admin?authSource=admin", "mongodb://u:SECRET@host/?readPreference=secondary", "mongodb://u:SECRET@host/?bad=%zz", "mongodb://u:SECRET@host/#fragment"} {
		if err := validateURI(uri); err == nil || strings.Contains(err.Error(), "SECRET") {
			t.Fatalf("URI validation unsafe: %v", err)
		}
	}
	for _, uri := range []string{"mongodb://u:p@a:27017,b:27017/?replicaSet=rs0&authSource=admin", "mongodb+srv://host/?authSource=admin"} {
		if err := validateURI(uri); err != nil {
			t.Fatal(err)
		}
	}
}

func TestURITimeoutPrecision(t *testing.T) {
	for _, key := range []string{"serverSelectionTimeoutMS", "connectTimeoutMS", "CONNECTTIMEOUTMS", "%73erverSelectionTimeoutMS"} {
		for _, value := range []string{"0", "1", "999", "1500", "-1000", "", "SECRET", "9223372037000", "1000&" + key + "=2000"} {
			uri := "mongodb://user:SECRET@host/?" + key + "=" + value
			for _, fromFile := range []bool{false, true} {
				values := map[string]string{"S3_BUCKET": "bucket", "MONGODB_URI": uri}
				if fromFile {
					path := filepath.Join(t.TempDir(), "uri")
					if err := os.WriteFile(path, []byte(uri+"\n"), 0600); err != nil {
						t.Fatal(err)
					}
					delete(values, "MONGODB_URI")
					values["MONGODB_URI_FILE"] = path
				}
				_, err := loadConfig(func(k string) (string, bool) { v, ok := values[k]; return v, ok })
				if err == nil || strings.Contains(err.Error(), "SECRET") {
					t.Fatalf("unsafe timeout validation for key=%s value=%s file=%t: %v", key, value, fromFile, err)
				}
			}
		}
	}
	for _, query := range []string{"serverSelectionTimeoutMS=1000", "connectTimeoutMS=2000", "connectTimeoutMS=1000&serverSelectionTimeoutMS=2000"} {
		testConfig(t, map[string]string{"S3_BUCKET": "bucket", "MONGODB_URI": "mongodb://host/?" + query})
	}
	for _, query := range []string{"connectTimeoutMS=1000&CONNECTTIMEOUTMS=2000", "serverSelectionTimeoutMS=1000&SERVERSELECTIONTIMEOUTMS=2000"} {
		if err := validateURI("mongodb://host/?" + query); err == nil {
			t.Fatalf("case-insensitive duplicate accepted: %s", query)
		}
	}
}

func TestUnsupportedOperationTimeoutsRejected(t *testing.T) {
	for _, key := range []string{"socketTimeoutMS", "timeoutMS", "SOCKETTIMEOUTMS", "TimeOutMS", "socket%54imeoutMS", "%74imeoutMS"} {
		for _, value := range []string{"1000", "0", "", "SECRET", "1000&" + key + "=2000"} {
			uri := "mongodb://user:SECRET@host/?connectTimeoutMS=1000&" + key + "=" + value
			for _, fromFile := range []bool{false, true} {
				values := map[string]string{"S3_BUCKET": "bucket", "MONGODB_URI": uri}
				if fromFile {
					path := filepath.Join(t.TempDir(), "uri")
					if err := os.WriteFile(path, []byte(uri+"\n"), 0600); err != nil {
						t.Fatal(err)
					}
					delete(values, "MONGODB_URI")
					values["MONGODB_URI_FILE"] = path
				}
				_, err := loadConfig(func(k string) (string, bool) { v, ok := values[k]; return v, ok })
				if err == nil || !strings.Contains(err.Error(), "does not support") || strings.Contains(err.Error(), "SECRET") {
					t.Fatalf("unsupported timeout key=%s file=%t was not safely rejected: %v", key, fromFile, err)
				}
			}
		}
	}
}

func TestGSSAPIRejectedAtURIValidation(t *testing.T) {
	if err := validateURI("mongodb://user@host/?authSource=%24external&authMechanism=gssapi"); err == nil || !strings.Contains(err.Error(), "GSSAPI") {
		t.Fatalf("GSSAPI validation: %v", err)
	}
}

func TestRepeatedReadConcern(t *testing.T) {
	for _, query := range []string{"readConcernLevel=local&ReadConcernLevel=majority", "readConcernLevel=local&readConcernLevel=majority", "readConcernLevel=majority&read%43oncernLevel=local"} {
		if err := validateURI("mongodb://host/?" + query); err == nil {
			t.Fatalf("accepted duplicate read concern: %s", query)
		}
	}
}
