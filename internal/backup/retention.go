package backup

import (
	"bufio"
	"context"
	"encoding/gob"
	"fmt"
	"io"
	"os"
	"time"

	"github.com/ajctrl/mongodb-backup-s3/internal/storage"
)

// S3 may timestamp multipart objects at initiation rather than completion.
// Compare its timestamp with the entire capture/upload interval, allowing for
// timestamp precision and small clock differences, before deleting anything.
const retentionClockTolerance = 5 * time.Minute

func (a *App) removeOldBackups(ctx context.Context, db, publishedKey string, started, completed time.Time, days int) error {
	// Spool managed keys while validating all pages. Deletion begins only after
	// the complete listing, timestamps and local clock have passed validation.
	spool, err := os.CreateTemp("", "mongodb-backup-s3-retention-")
	if err != nil {
		return err
	}
	defer os.Remove(spool.Name())
	defer spool.Close()
	buffer := bufio.NewWriter(spool)
	enc := gob.NewEncoder(buffer)
	var published, newest time.Time
	err = a.Store.Walk(ctx, a.Config.timestampPrefix(db), func(obj storage.Object) error {
		_, managed := a.Config.generationFromKey(db, obj.Key)
		if !managed && obj.Key != publishedKey {
			return nil
		}
		if obj.LastModified.IsZero() {
			return fmt.Errorf("missing modification time for %q", obj.Key)
		}
		if obj.Key == publishedKey {
			published = obj.LastModified
		}
		if !managed {
			return nil
		}
		if obj.LastModified.After(newest) {
			newest = obj.LastModified
		}
		return enc.Encode(obj)
	})
	if err != nil {
		return err
	}
	if err := buffer.Flush(); err != nil {
		return err
	}
	if _, err := spool.Seek(0, io.SeekStart); err != nil {
		return err
	}
	if published.IsZero() {
		return fmt.Errorf("retention refused: newly published backup %q is missing from S3 listing", publishedKey)
	}
	if completed.Before(started) || published.Before(started.Add(-retentionClockTolerance)) || published.After(completed.Add(retentionClockTolerance)) {
		return fmt.Errorf("retention refused: S3 timestamp %s is outside the backup interval %s to %s (clock tolerance %s); backup saved, no objects deleted", published.Format(time.RFC3339Nano), started.Format(time.RFC3339Nano), completed.Format(time.RFC3339Nano), retentionClockTolerance)
	}
	// Use the new object's S3 timestamp, not the host clock, as the age reference.
	cutoff := published.Add(-time.Duration(days) * 24 * time.Hour)
	batch := make([]string, 0, storage.MaxDeleteKeys)
	dec := gob.NewDecoder(bufio.NewReader(spool))
	for {
		var obj storage.Object
		err := dec.Decode(&obj)
		if err == io.EOF {
			break
		}
		if err != nil {
			return err
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		// Preserve the published generation and all ties for newest. This also
		// leaves at least one timestamp generation when publishing a fixed key.
		if obj.Key == publishedKey || obj.LastModified.Equal(newest) {
			continue
		}
		if obj.LastModified.Before(cutoff) {
			batch = append(batch, obj.Key)
			if len(batch) == storage.MaxDeleteKeys {
				if err := a.Store.DeleteBatch(ctx, batch); err != nil {
					return err
				}
				batch = batch[:0]
			}
		}
	}
	if len(batch) > 0 {
		return a.Store.DeleteBatch(ctx, batch)
	}
	return nil
}
