package backup

import (
	"context"
	"io"
	"os"
	"strings"
	"time"

	"github.com/ajctrl/mongodb-backup-s3/internal/storage"
)

type App struct {
	Config         Config
	Store          storage.Store
	Out, Err       io.Writer
	now            func() time.Time
	lockPath       string
	newSource      func(context.Context, Config) (Source, error)
	targetVersions func(context.Context, Config) (Snapshot, error)
}

func New(c Config, s storage.Store, out, stderr io.Writer) *App {
	return &App{
		Config: c, Store: s, Out: out, Err: stderr,
		now: time.Now, lockPath: "/tmp/mongodb-backup-s3.lock",
		newSource: NewSource, targetVersions: targetVersions,
	}
}

func (a *App) withRunner(lock *os.File, action func(commandRunner) error) error {
	redacted := newSecretWriter(a.Err, a.Config)
	defer redacted.Flush()
	var authMechanism string
	if u, err := mongoURIOptions(a.Config.URI); err == nil {
		for key, values := range u.query {
			if strings.EqualFold(key, "authMechanism") && len(values) == 1 {
				authMechanism = values[0]
			}
		}
	}
	r := commandRunner{authMechanism: authMechanism, passphrase: a.Config.Passphrase, stderr: redacted, lock: lock}
	return action(r.withURI(a.Config.URI))
}

func (a *App) connectionArgs() []string {
	var args []string
	if a.Config.TLSCA != "" {
		args = append(args, "--ssl", "--sslCAFile="+a.Config.TLSCA)
	}
	return args
}
