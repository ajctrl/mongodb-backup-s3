package backup

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"strings"
	"syscall"
)

type commandRunner struct {
	authMechanism string
	defaults      string
	passphrase    string
	stderr        io.Writer
	lock          *os.File
}

func (r commandRunner) run(ctx context.Context, stdout io.Writer, name string, args ...string) error {
	return r.runInput(ctx, nil, stdout, name, args...)
}

func (r commandRunner) runInput(ctx context.Context, stdin io.Reader, stdout io.Writer, name string, args ...string) error {
	cmd, closeFiles, err := r.command(ctx, name, args...)
	if err != nil {
		return err
	}
	defer closeFiles()
	cmd.Stdin = stdin
	if name != "mongorestore" {
		cmd.Stdout = stdout
	}
	// Streaming stdout may still be draining after the producer exits.
	cmd.WaitDelay = 0
	return commandError(ctx, name, cmd.Run())
}

func (r commandRunner) command(ctx context.Context, name string, args ...string) (*exec.Cmd, func(), error) {
	cmd := exec.CommandContext(ctx, name, args...)
	// Restore errors can contain complete BSON documents on either stream.
	if name != "mongorestore" {
		cmd.Stderr = r.stderr
	}
	authMechanism := ""
	if name == "mongodump" || name == "mongorestore" {
		authMechanism = r.authMechanism
	}
	cmd.Env = childEnvironment(authMechanism)
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	if r.lock != nil {
		// The dump/encryption child keeps the lock if the parent is killed abruptly.
		cmd.ExtraFiles = []*os.File{r.lock}
	}
	closeFiles := func() {}
	if name == "gpg" || name == "mongorestore" || name == "mongodump" {
		secret := r.defaults
		fd := 3 + len(cmd.ExtraFiles)
		flags := []string{fmt.Sprintf("--config=/proc/self/fd/%d", fd)}
		if name == "gpg" {
			secret = r.passphrase
			flags = []string{"--passphrase-fd", fmt.Sprint(fd)}
		}
		file, err := anonymousSecret(secret)
		if err != nil {
			return nil, nil, err
		}
		cmd.ExtraFiles = append(cmd.ExtraFiles, file)
		cmd.Args = append(append(cmd.Args[:1:1], flags...), args...)
		closeFiles = func() { file.Close() }
	}
	cmd.Cancel = func() error {
		err := syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL)
		if errors.Is(err, syscall.ESRCH) {
			return os.ErrProcessDone
		}
		return err
	}
	return cmd, closeFiles, nil
}

// Unlink before writing credentials or backup bytes. The kernel reclaims the
// contents when the last descriptor closes, even if the process is killed.
func anonymousFile() (*os.File, error) {
	f, err := os.CreateTemp("", "mongodb-backup-s3-fd-")
	if err != nil {
		return nil, err
	}
	if err := os.Remove(f.Name()); err != nil {
		f.Close()
		return nil, err
	}
	return f, nil
}

func anonymousSecret(secret string) (*os.File, error) {
	f, err := anonymousFile()
	if err != nil {
		return nil, err
	}
	if _, err := f.WriteString(secret); err != nil {
		f.Close()
		return nil, err
	}
	if _, err := f.Seek(0, io.SeekStart); err != nil {
		f.Close()
		return nil, err
	}
	return f, nil
}

func commandError(ctx context.Context, name string, err error) error {
	if err != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		// Keep command arguments and configuration out of error messages.
		return fmt.Errorf("%s failed: %w", name, err)
	}
	return nil
}

func childEnvironment(authMechanism string) []string {
	var result []string
	for _, entry := range os.Environ() {
		key, _, _ := strings.Cut(entry, "=")
		// The Kubernetes OIDC provider on EKS only reads the token file path.
		allowAWS := authMechanism == "MONGODB-AWS" || (authMechanism == "MONGODB-OIDC" && key == "AWS_WEB_IDENTITY_TOKEN_FILE")
		if strings.HasPrefix(key, "S3_") || (!allowAWS && strings.HasPrefix(key, "AWS_")) ||
			strings.HasPrefix(key, "MONGODB_") || key == "PASSPHRASE" {
			continue
		}
		result = append(result, entry)
	}
	return result
}

func acquireLock(path string) (*os.File, error) {
	file, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY, 0600)
	if err != nil {
		return nil, fmt.Errorf("open backup lock: %w", err)
	}
	if err := syscall.Flock(int(file.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		file.Close()
		return nil, fmt.Errorf("Could not acquire backup lock; another backup may already be running: %w", err)
	}
	// Close releases the lock. Never unlink it or explicitly unlock the shared
	// file description: any surviving child must retain its inherited lock.
	return file, nil
}

func (r commandRunner) withURI(uri string) commandRunner {
	encoded, _ := json.Marshal(uri)
	r.defaults = "uri: " + string(encoded) + "\n"
	return r
}

// A producer failure is propagated as a read error, never as successful EOF.
func produceEncrypted(ctx context.Context, out io.Writer, r commandRunner, encrypted bool, produce func(context.Context, io.Writer) error) error {
	if !encrypted {
		return produce(ctx, out)
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	// Pass a file descriptor directly to GPG. An io.Pipe would make os/exec
	// wait for a stdin copier blocked on the producer even after GPG exits.
	reader, writer, err := os.Pipe()
	if err != nil {
		return err
	}
	defer reader.Close()
	defer writer.Close()
	// Only close the producer's end on cancellation. The reader must remain
	// open until runInput returns so it cannot race with exec reading its FD.
	stop := context.AfterFunc(ctx, func() { writer.Close() })
	defer stop()
	done := make(chan error, 1)
	go func() {
		err := produce(ctx, writer)
		writer.Close()
		done <- err
	}()
	var encryptedBytes byteCount
	err = r.runInput(ctx, reader, io.MultiWriter(out, &encryptedBytes), "gpg", "--symmetric", "--batch", "--pinentry-mode", "loopback", "--output", "-")
	// GPG no longer consumes input, even if it exited successfully. Stop both
	// a dump waiting for server data and a producer blocked writing the pipe.
	cancel()
	reader.Close()
	writer.Close()
	// OS pipes cannot carry producer errors. Join the result before the outer
	// upload pipe can signal successful EOF and publish the backup.
	if err := errors.Join(err, <-done); err != nil {
		return err
	}
	if encryptedBytes == 0 {
		return errors.New("GPG produced empty output")
	}
	return nil
}

// Read stdout directly so validation can stop a bad dump without buffering
// the archive or leaving a producer blocked on a full pipe.
func (r commandRunner) dump(ctx context.Context, dst io.Writer, db string, args ...string) error {
	cmd, closeFiles, err := r.command(ctx, "mongodump", args...)
	if err != nil {
		return err
	}
	defer closeFiles()
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return err
	}
	if err := cmd.Start(); err != nil {
		return commandError(ctx, "mongodump", err)
	}
	err = copyArchive(dst, stdout, db)
	if err != nil {
		_ = cmd.Cancel()
	}
	return errors.Join(err, commandError(ctx, "mongodump", cmd.Wait()))
}
