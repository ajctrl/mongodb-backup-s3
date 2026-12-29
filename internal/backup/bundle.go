package backup

import (
	"archive/zip"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path"
	"slices"
	"strings"
	"time"
	"unicode/utf8"
)

const (
	dataArchive     = "data.archive.gz"
	authArchive     = "auth.archive.gz"
	maxManifestSize = 4 * 1024 * 1024
)

type FileRecord struct {
	Size   int64  `json:"size"`
	SHA256 string `json:"sha256"`
}

type Manifest struct {
	ExcludedConfigCollections []string              `json:"excluded_config_collections,omitempty"`
	ObservedDatabases         []string              `json:"observed_databases,omitempty"`
	FormatVersion             int                   `json:"format_version"`
	Mode                      string                `json:"mode"`
	Database                  string                `json:"database,omitempty"`
	Oplog                     bool                  `json:"oplog"`
	StartedAt                 time.Time             `json:"started_at"`
	CompletedAt               time.Time             `json:"completed_at"`
	ServerVersion             string                `json:"server_version"`
	FCV                       string                `json:"feature_compatibility_version"`
	ToolsVersion              string                `json:"tools_version"`
	ConfigIncluded            bool                  `json:"config_included"`
	Files                     map[string]FileRecord `json:"files"`
}

type byteCount int64

func (n *byteCount) Write(p []byte) (int, error) {
	*n += byteCount(len(p))
	return len(p), nil
}

// ZIP64 supports unknown stream lengths: no full dump is staged on disk or RAM.
// The ZIP footer and successful EOF are published only after every component succeeds.
func (a *App) writeBundle(ctx context.Context, out io.Writer, d *databaseDump) error {
	z := zip.NewWriter(out)
	m := Manifest{
		FormatVersion: 1, Mode: a.Config.BackupMode, Database: d.name,
		Oplog: a.Config.BackupMode == ModeFull, StartedAt: d.times.dumpStarted,
		ServerVersion: d.snapshot.ServerVersion, FCV: d.snapshot.FCV,
		ToolsVersion: d.toolsVersion, ConfigIncluded: a.Config.ConfigDir != "",
		Files: make(map[string]FileRecord),
	}
	add := func(name string, produce func(io.Writer) error) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		if !safeMember(name) || !allowedMember(name) || name == "manifest.json" {
			return fmt.Errorf("unsupported backup member name %q", name)
		}
		if _, exists := m.Files[name]; exists {
			return fmt.Errorf("duplicate backup member %q", name)
		}
		h := &zip.FileHeader{Name: name, Method: zip.Deflate}
		if strings.HasSuffix(name, ".archive.gz") {
			h.Method = zip.Store
		}
		h.SetMode(0600)
		dst, err := z.CreateHeader(h)
		if err != nil {
			return err
		}
		var size byteCount
		digest := sha256.New()
		if err := produce(io.MultiWriter(dst, digest, &size)); err != nil {
			return err
		}
		m.Files[name] = FileRecord{Size: int64(size), SHA256: hex.EncodeToString(digest.Sum(nil))}
		return nil
	}
	hasMetadata := a.Config.BackupMode != ModePartial || len(d.snapshot.ReplicaSet) > 0
	if hasMetadata {
		if err := add("replica-set.json", func(w io.Writer) error { _, err := w.Write(d.snapshot.ReplicaSet); return err }); err != nil {
			return err
		}
	}
	if err := captureConfig(ctx, a.Config.ConfigDir, func(name string, r io.Reader) (string, error) {
		err := add(name, func(w io.Writer) error { _, err := io.Copy(w, r); return err })
		return m.Files[name].SHA256, err
	}); err != nil {
		return err
	}
	if m.Mode == ModePerDatabase || m.Mode == ModePartial {
		if err := checkDatabase(ctx, d.source, d.name, m.Mode == ModePartial); err != nil {
			return err
		}
	}
	if err := add(dataArchive, func(w io.Writer) error { return d.runner.dump(ctx, w, d.name, a.dumpArgs(d, false)...) }); err != nil {
		return err
	}
	if a.Config.BackupMode == ModePerDatabase {
		// MongoDB users can be defined on admin while granting access to app DBs.
		// Preserve the complete admin authentication catalog, restored explicitly.
		if err := add(authArchive, func(w io.Writer) error { return d.runner.dump(ctx, w, "admin", a.dumpArgs(d, true)...) }); err != nil {
			return err
		}
	}
	if err := a.verifyDump(ctx, d, &m); err != nil {
		return err
	}
	m.CompletedAt = a.now().UTC()
	d.times.dumpCompleted = m.CompletedAt
	if err := m.validateMetadata(); err != nil {
		return err
	}
	manifest, err := json.Marshal(m)
	if err != nil {
		return err
	}
	if len(manifest) > maxManifestSize {
		return fmt.Errorf("backup manifest exceeds 4 MiB; reduce configuration file count")
	}
	w, err := z.CreateHeader(&zip.FileHeader{Name: "manifest.json", Method: zip.Deflate})
	if err != nil {
		return err
	}
	if _, err := w.Write(manifest); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	return z.Close()
}

func (a *App) verifyDump(ctx context.Context, d *databaseDump, m *Manifest) error {
	snapshot := d.snapshot
	after, err := d.source.Inspect(ctx, m.Mode)
	if err != nil {
		return err
	}
	if snapshot.ElectionID != after.ElectionID {
		return fmt.Errorf("primary election changed during backup")
	}
	if !bytes.Equal(snapshot.ReplicaSet, after.ReplicaSet) || snapshot.FCV != after.FCV || snapshot.ServerVersion != after.ServerVersion {
		return fmt.Errorf("replica set configuration or server version changed during backup")
	}
	// Recheck before the producer can signal EOF and S3 can publish the object.
	switch m.Mode {
	case ModeFull:
		names, err := d.source.Databases(ctx, false, "")
		if err != nil {
			return fmt.Errorf("%w: %w", errFullInventoryLost, err)
		}
		if err := validateFullInventory(names); err != nil {
			return err
		}
		m.ObservedDatabases = names
		excluded := append(snapshot.ExcludedConfigCollections, after.ExcludedConfigCollections...)
		slices.Sort(excluded)
		m.ExcludedConfigCollections = slices.Compact(excluded)
		if len(m.ExcludedConfigCollections) > 0 {
			fmt.Fprintf(a.Err, "Warning: full dump excludes these config database collections: %q. Recorded in manifest.\n", m.ExcludedConfigCollections)
		}
	case ModePartial, ModePerDatabase:
		if err := checkDatabase(ctx, d.source, d.name, m.Mode == ModePartial); err != nil {
			return err
		}
	}
	return nil
}

func (m Manifest) validateMetadata() error {
	// Even a dump of an empty collection has a nonempty archive header.
	// Check both when publishing and when reading an existing bundle.
	for _, name := range []string{dataArchive, authArchive} {
		if file, ok := m.Files[name]; ok && file.Size == 0 {
			return fmt.Errorf("empty MongoDB archive %q", name)
		}
	}
	_, hasMetadata := m.Files["replica-set.json"]
	if !hasMetadata && m.Mode != ModePartial {
		return fmt.Errorf("missing replica metadata")
	}
	if m.Mode != ModePartial && (m.ServerVersion == "" || m.FCV == "") {
		return fmt.Errorf("inconsistent replica metadata")
	}
	if m.ToolsVersion == "" || m.StartedAt.IsZero() || m.CompletedAt.IsZero() {
		return fmt.Errorf("incomplete backup manifest")
	}
	if m.CompletedAt.Before(m.StartedAt) {
		return fmt.Errorf("backup completion precedes start; system clock moved backwards")
	}
	return nil
}

func safeMember(name string) bool {
	// JSON replaces invalid UTF-8, which would change the manifest's member keys.
	return name != "" && utf8.ValidString(name) && !strings.ContainsAny(name, "\\:\x00") && !strings.HasPrefix(name, "/") && path.Clean(name) == name && name != "." && name != ".." && !strings.HasPrefix(name, "../")
}

func allowedMember(name string) bool {
	return name == "manifest.json" || name == "replica-set.json" || name == dataArchive || name == authArchive || strings.HasPrefix(name, "config/")
}

// validateBundle reads every member to EOF (ZIP CRC + manifest SHA-256) before
// any database import, including components the selected operation won't use.
func validateBundle(ctx context.Context, z *zip.Reader, c Config) (Manifest, error) {
	var m Manifest
	files := map[string]*zip.File{}
	for _, f := range z.File {
		if !safeMember(f.Name) || !allowedMember(f.Name) || f.FileInfo().IsDir() || f.Mode()&os.ModeType != 0 {
			return m, fmt.Errorf("invalid backup bundle member")
		}
		if files[f.Name] != nil {
			return m, fmt.Errorf("duplicate backup bundle member")
		}
		files[f.Name] = f
	}
	mf := files["manifest.json"]
	if mf == nil || mf.UncompressedSize64 > maxManifestSize {
		return m, fmt.Errorf("missing or oversized backup manifest")
	}
	r, err := mf.Open()
	if err != nil {
		return m, err
	}
	b, err := io.ReadAll(io.LimitReader(r, maxManifestSize+1))
	err = errors.Join(err, r.Close())
	if err != nil {
		return m, err
	}
	if len(b) > maxManifestSize {
		return m, fmt.Errorf("oversized backup manifest")
	}
	if err := json.Unmarshal(b, &m); err != nil {
		return m, fmt.Errorf("invalid backup manifest")
	}
	if m.FormatVersion != 1 || m.Mode != c.BackupMode || m.Oplog != (m.Mode == ModeFull) || m.Database != c.Database {
		return m, fmt.Errorf("backup manifest does not match selected mode/database")
	}
	if err := m.validateMetadata(); err != nil {
		return m, err
	}
	if files[dataArchive] == nil || (m.Mode == ModePerDatabase && files[authArchive] == nil) {
		return m, fmt.Errorf("backup is missing required components")
	}
	if m.Mode != ModePerDatabase && files[authArchive] != nil {
		return m, fmt.Errorf("unexpected authentication archive in %s bundle", m.Mode)
	}
	if len(m.Files) != len(files)-1 {
		return m, fmt.Errorf("backup manifest file inventory mismatch")
	}
	configs := 0
	for name, f := range files {
		if name == "manifest.json" {
			continue
		}
		record, ok := m.Files[name]
		if !ok || record.Size < 0 || uint64(record.Size) != f.UncompressedSize64 {
			return m, fmt.Errorf("backup file size mismatch for %q", name)
		}
		if strings.HasPrefix(name, "config/") {
			configs++
		}
		r, err := f.Open()
		if err != nil {
			return m, err
		}
		h := sha256.New()
		var n byteCount
		dst := io.MultiWriter(h, &n)
		src := contextReader{ctx: ctx, r: r}
		switch name {
		case dataArchive:
			err = copyArchive(dst, src, m.Database)
		case authArchive:
			err = copyArchive(dst, src, "admin")
		default:
			_, err = io.Copy(dst, src)
		}
		err = errors.Join(err, r.Close())
		if err != nil {
			return m, fmt.Errorf("verify backup member %q: %w", name, err)
		}
		if int64(n) != record.Size || hex.EncodeToString(h.Sum(nil)) != record.SHA256 {
			return m, fmt.Errorf("backup checksum mismatch for %q", name)
		}
	}
	if m.ConfigIncluded != (configs > 0) {
		return m, fmt.Errorf("configuration inventory mismatch")
	}
	return m, nil
}

type contextReader struct {
	ctx context.Context
	r   io.Reader
}

func (r contextReader) Read(p []byte) (int, error) {
	if err := r.ctx.Err(); err != nil {
		return 0, err
	}
	return r.r.Read(p)
}

func zipMember(z *zip.Reader, name string) (*zip.File, error) {
	for _, f := range z.File {
		if f.Name == name {
			return f, nil
		}
	}
	return nil, fmt.Errorf("missing backup member %q", name)
}
