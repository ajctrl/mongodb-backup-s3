package backup

import (
	"archive/zip"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"

	"golang.org/x/sys/unix"
)

func (a *App) ExtractConfig(ctx context.Context, dest string, args []string) error {
	if dest == "" {
		return fmt.Errorf("extract-config requires an output directory")
	}
	selection, err := a.Config.validateRestore(args)
	if err != nil {
		return err
	}
	dest, err = filepath.Abs(dest)
	if err != nil {
		return err
	}
	if err := checkConfigDestination(dest); err != nil {
		return err
	}
	dir, err := os.MkdirTemp(filepath.Dir(dest), ".mongodb-config-")
	if err != nil {
		return err
	}
	defer os.RemoveAll(dir)
	return a.withRunner(nil, func(r commandRunner) error {
		return a.withBundle(ctx, selection, r, func(z *zip.Reader, _ Manifest) error {
			if err := extractConfiguration(ctx, z, dir, dest); err != nil {
				return err
			}
			fmt.Fprintln(a.Out, "Configuration extracted; review paths, hosts, permissions and certificates before applying.")
			return nil
		})
	})
}

func copyMember(ctx context.Context, f *zip.File, dest string) error {
	r, err := f.Open()
	if err != nil {
		return err
	}
	defer r.Close()
	w, err := os.OpenFile(dest, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if err != nil {
		return err
	}
	_, err = io.Copy(w, contextReader{ctx: ctx, r: r})
	return errors.Join(err, w.Close())
}

func checkConfigDestination(dest string) error {
	if _, err := os.Lstat(dest); err == nil {
		return fmt.Errorf("configuration output directory must not already exist")
	} else if !os.IsNotExist(err) {
		return err
	}
	parent, err := os.Stat(filepath.Dir(dest))
	if err != nil {
		return err
	}
	if !parent.IsDir() {
		return fmt.Errorf("configuration output parent must be a directory")
	}
	return nil
}

func extractConfiguration(ctx context.Context, z *zip.Reader, dir, dest string) error {
	for _, f := range z.File {
		if f.Name != "manifest.json" && f.Name != "replica-set.json" && !strings.HasPrefix(f.Name, "config/") {
			continue
		}
		if !safeMember(f.Name) {
			return fmt.Errorf("invalid configuration member")
		}
		target := filepath.Join(dir, filepath.FromSlash(f.Name))
		if err := os.MkdirAll(filepath.Dir(target), 0700); err != nil {
			return err
		}
		if err := copyMember(ctx, f, target); err != nil {
			return err
		}
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	// Never replace a destination created after the preflight.
	return unix.Renameat2(unix.AT_FDCWD, dir, unix.AT_FDCWD, dest, unix.RENAME_NOREPLACE)
}
