package backup

import (
	"crypto/rand"
	"fmt"
	"regexp"
	"strings"
	"time"
)

const timestampLayout = "2006-01-02T15:04:05"

var generationPattern = regexp.MustCompile(`^[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}-[0-9a-f]{32}$`)

func validGeneration(name string) bool {
	if !generationPattern.MatchString(name) {
		return false
	}
	_, err := time.Parse(timestampLayout, name[:len(timestampLayout)])
	return err == nil
}

func encodeComponent(value string) string {
	const hex = "0123456789ABCDEF"
	var result strings.Builder
	for i := 0; i < len(value); i++ {
		b := value[i]
		if b >= 'a' && b <= 'z' || b >= 'A' && b <= 'Z' || b >= '0' && b <= '9' || strings.ContainsRune("-._~", rune(b)) {
			result.WriteByte(b)
		} else {
			result.WriteByte('%')
			result.WriteByte(hex[b>>4])
			result.WriteByte(hex[b&15])
		}
	}
	return result.String()
}

func (c Config) fileType() string {
	if c.Passphrase != "" {
		return ".zip.gpg"
	}
	return ".zip"
}

func (c Config) timestampPrefix(database string) string {
	p := strings.TrimRight(c.Prefix, "/")
	if p != "" {
		p += "/"
	}
	if c.BackupMode == "full" {
		return p + "full/"
	}
	return p + c.BackupMode + "/" + encodeComponent(database) + "/"
}

func (c Config) fixedKey(database string) string {
	return c.timestampPrefix(database) + "latest" + c.fileType()
}

func (c Config) backupKey(database string, now time.Time) string {
	if c.FilenameMode == "fixed" {
		return c.fixedKey(database)
	}
	var id [16]byte
	rand.Read(id[:]) // crypto/rand.Read always fills the buffer or terminates the process.
	return c.timestampPrefix(database) + now.UTC().Format(timestampLayout) + fmt.Sprintf("-%x", id) + c.fileType()
}

func (c Config) isTimestampBackup(database, key string) bool {
	prefix := c.timestampPrefix(database)
	if !strings.HasPrefix(key, prefix) {
		return false
	}
	name := strings.TrimSuffix(strings.TrimPrefix(key, prefix), ".gpg")
	return strings.HasSuffix(name, ".zip") && validGeneration(strings.TrimSuffix(name, ".zip"))
}
