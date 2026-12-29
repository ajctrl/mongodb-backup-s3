package backup

import (
	"fmt"
	"os"
	"strconv"
	"strings"

	"github.com/ajctrl/mongodb-backup-s3/internal/storage"
)

type Config struct {
	URI, TLSCA, ReadPreference, ConfigDir                string
	Database, BackupAll, BackupMode                      string
	Databases, Exclude                                   []string
	Prefix, Passphrase, KeepDays, FilenameMode, Schedule string
	RestoreDrop, AllowUnknownSourceVersion               bool
	AllowNonemptyFullRestore                             bool
	AllowUnversionedOverwrite                            bool
	ParallelCollections                                  int
	Storage                                              storage.Config
}

func LoadConfig() (Config, error) { return loadConfig(os.LookupEnv) }

func loadConfig(lookup func(string) (string, bool)) (Config, error) {
	get := func(key string) string { value, _ := lookup(key); return value }
	valueOr := func(key, fallback string) string {
		if v := get(key); v != "" {
			return v
		}
		return fallback
	}
	prefix, present := lookup("S3_PREFIX")
	if !present {
		prefix = "backup"
	}
	c := Config{
		URI: get("MONGODB_URI"), TLSCA: get("MONGODB_TLS_CA_FILE"), ReadPreference: valueOr("MONGODB_READ_PREFERENCE", "primary"), ConfigDir: get("MONGODB_CONFIG_DIR"),
		Database: get("MONGODB_DATABASE"), BackupAll: valueOr("MONGODB_BACKUP_ALL", "false"), BackupMode: valueOr("BACKUP_MODE", "full"),
		Prefix: prefix, Passphrase: get("PASSPHRASE"), KeepDays: get("BACKUP_KEEP_DAYS"), FilenameMode: valueOr("BACKUP_FILENAME_MODE", "timestamp"), Schedule: get("SCHEDULE"),
		Storage: storage.Config{Bucket: get("S3_BUCKET"), Region: valueOr("S3_REGION", "us-west-1"), Endpoint: get("S3_ENDPOINT"), AccessKeyID: get("S3_ACCESS_KEY_ID"), SecretAccessKey: get("S3_SECRET_ACCESS_KEY"), SessionToken: get("S3_SESSION_TOKEN")},
	}
	for _, list := range []struct {
		name string
		dest *[]string
	}{{"MONGODB_DATABASES", &c.Databases}, {"MONGODB_DATABASES_EXCLUDE", &c.Exclude}} {
		names, err := parseDatabaseList(get(list.name))
		if err != nil {
			return c, fmt.Errorf("%s: %w", list.name, err)
		}
		*list.dest = names
	}
	if p := get("MONGODB_URI_FILE"); p != "" {
		if c.URI != "" {
			return c, fmt.Errorf("set only one of MONGODB_URI and MONGODB_URI_FILE")
		}
		b, err := os.ReadFile(p)
		if err != nil {
			return c, fmt.Errorf("read MONGODB_URI_FILE: %w", err)
		}
		c.URI = strings.TrimRight(string(b), "\r\n")
	}
	if c.Storage.Bucket == "" {
		return c, fmt.Errorf("set S3_BUCKET")
	}
	if c.URI != "" {
		if err := validateURI(c.URI); err != nil {
			return c, err
		}
	}
	if c.BackupMode != "full" && c.BackupMode != "per-database" && c.BackupMode != "partial" {
		return c, fmt.Errorf("BACKUP_MODE must be full, per-database, or partial (restore only)")
	}
	if c.BackupAll != "true" && c.BackupAll != "false" {
		return c, fmt.Errorf("MONGODB_BACKUP_ALL must be true or false")
	}
	if c.FilenameMode != "timestamp" && c.FilenameMode != "fixed" {
		return c, fmt.Errorf("BACKUP_FILENAME_MODE must be timestamp or fixed")
	}
	if value, present := lookup("BACKUP_ALLOW_UNVERSIONED_OVERWRITE"); present {
		if value != "true" && value != "false" {
			return c, fmt.Errorf("BACKUP_ALLOW_UNVERSIONED_OVERWRITE must be true or false")
		}
		c.AllowUnversionedOverwrite = value == "true"
	}
	if strings.ContainsAny(c.Passphrase, "\r\n") {
		return c, fmt.Errorf("PASSPHRASE must not contain newlines")
	}
	switch c.ReadPreference {
	case "primary", "primaryPreferred", "secondary", "secondaryPreferred", "nearest":
	default:
		return c, fmt.Errorf("invalid MONGODB_READ_PREFERENCE")
	}
	drop := valueOr("MONGODB_RESTORE_DROP", "false")
	if drop != "true" && drop != "false" {
		return c, fmt.Errorf("MONGODB_RESTORE_DROP must be true or false")
	}
	c.RestoreDrop = drop == "true"
	allowUnknown := valueOr("MONGODB_RESTORE_ALLOW_UNKNOWN_SOURCE_VERSION", "false")
	if allowUnknown != "true" && allowUnknown != "false" {
		return c, fmt.Errorf("MONGODB_RESTORE_ALLOW_UNKNOWN_SOURCE_VERSION must be true or false")
	}
	c.AllowUnknownSourceVersion = allowUnknown == "true"
	allowNonempty := valueOr("MONGODB_RESTORE_ALLOW_NONEMPTY_TARGET", "false")
	if allowNonempty != "true" && allowNonempty != "false" {
		return c, fmt.Errorf("MONGODB_RESTORE_ALLOW_NONEMPTY_TARGET must be true or false")
	}
	c.AllowNonemptyFullRestore = allowNonempty == "true"
	n, err := strconv.Atoi(valueOr("MONGODB_PARALLEL_COLLECTIONS", "4"))
	if err != nil || n < 1 || n > 128 {
		return c, fmt.Errorf("MONGODB_PARALLEL_COLLECTIONS must be between 1 and 128")
	}
	c.ParallelCollections = n
	n, err = strconv.Atoi(valueOr("S3_UPLOAD_PART_SIZE_MB", "8"))
	if err != nil || n < 5 || n > 5120 {
		return c, fmt.Errorf("S3_UPLOAD_PART_SIZE_MB must be between 5 and 5120 MiB")
	}
	c.Storage.UploadPartSizeBytes = int64(n) * 1024 * 1024
	return c, nil
}

func (c Config) validateBackup() (int, error) {
	if err := c.requireConnection(); err != nil {
		return 0, err
	}
	if c.BackupMode == "full" {
		if c.Database != "" || len(c.Databases) > 0 || len(c.Exclude) > 0 || c.BackupAll == "true" {
			return 0, fmt.Errorf("full backup requires clearing all MongoDB database selectors")
		}
	} else if c.BackupMode == "per-database" {
		if err := c.requireDatabaseAuthSource(); err != nil {
			return 0, err
		}
		if c.BackupAll == "true" && (c.Database != "" || len(c.Databases) > 0) {
			return 0, fmt.Errorf("MONGODB_BACKUP_ALL cannot be combined with explicit databases")
		}
		if c.BackupAll != "true" && c.Database == "" && len(c.Databases) == 0 {
			return 0, fmt.Errorf("set MONGODB_DATABASE, MONGODB_DATABASES or MONGODB_BACKUP_ALL=true")
		}
		if len(c.Exclude) > 0 && c.BackupAll != "true" {
			return 0, fmt.Errorf("MONGODB_DATABASES_EXCLUDE requires MONGODB_BACKUP_ALL=true")
		}
		if len(c.Databases) > 0 {
			if err := validateDatabases(c.Databases); err != nil {
				return 0, err
			}
		} else if c.Database != "" {
			if err := validateDatabases([]string{c.Database}); err != nil {
				return 0, err
			}
		}
		for _, name := range c.Exclude {
			if err := validateDatabaseName(name); err != nil {
				return 0, err
			}
		}
	} else {
		return 0, fmt.Errorf("backup requires BACKUP_MODE=full or per-database; partial is selected automatically and can be specified only for recovery")
	}
	if c.KeepDays == "" {
		return 0, nil
	}
	if c.KeepDays[0] == '0' || strings.IndexFunc(c.KeepDays, func(r rune) bool { return r < '0' || r > '9' }) >= 0 {
		return 0, fmt.Errorf("BACKUP_KEEP_DAYS must be a positive integer without leading zeros")
	}
	n, err := strconv.Atoi(c.KeepDays)
	if err != nil || n < 1 || n > 36500 {
		return 0, fmt.Errorf("BACKUP_KEEP_DAYS must be between 1 and 36500")
	}
	return n, nil
}
