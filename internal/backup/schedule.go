package backup

import (
	"context"
	"fmt"
	"strings"
	"time"
	_ "time/tzdata"

	"github.com/robfig/cron/v3"
)

func parseSchedule(spec string) (cron.Schedule, error) {
	fields := strings.Fields(spec)
	expr := fields
	if len(fields) > 0 && (strings.HasPrefix(fields[0], "TZ=") || strings.HasPrefix(fields[0], "CRON_TZ=")) {
		_, zone, _ := strings.Cut(fields[0], "=")
		if zone == "" || len(fields) < 2 {
			return nil, fmt.Errorf("timezone requires a name and a schedule")
		}
		expr = fields[1:]
	}
	if len(expr) > 0 && expr[0] == "@every" {
		if len(expr) != 2 {
			return nil, fmt.Errorf("@every requires one duration")
		}
		d, err := time.ParseDuration(expr[1])
		if err != nil || d < time.Second || d%time.Second != 0 {
			return nil, fmt.Errorf("@every requires a positive whole number of seconds")
		}
	}
	parser := cron.NewParser(cron.SecondOptional | cron.Minute | cron.Hour | cron.Dom | cron.Month | cron.Dow | cron.Descriptor)
	return parser.Parse(strings.Join(fields, " "))
}

func (a *App) Run(ctx context.Context) error {
	if a.Config.Schedule == "" {
		return a.Backup(ctx)
	}
	if _, err := a.Config.validateBackup(); err != nil {
		return err
	}
	schedule, err := parseSchedule(a.Config.Schedule)
	if err != nil {
		return fmt.Errorf("invalid SCHEDULE: %w", err)
	}
	if schedule.Next(a.now()).IsZero() {
		return fmt.Errorf("SCHEDULE has no future execution time")
	}
	scheduler := cron.New()
	scheduler.Schedule(schedule, cron.FuncJob(func() {
		if err := a.Backup(ctx); err != nil {
			fmt.Fprintf(a.Err, "Scheduled backup failed: %v\n", err)
		}
	}))
	fmt.Fprintf(a.Out, "Scheduling backups: %s\n", a.Config.Schedule)
	scheduler.Start()
	<-ctx.Done()
	<-scheduler.Stop().Done()
	return ctx.Err()
}
