package internal

import (
	"context"
	"fmt"

	"github.com/gosoline-project/sqlc"
	"github.com/justtrackio/gosoline/pkg/cfg"
	"github.com/justtrackio/gosoline/pkg/kernel"
	"github.com/justtrackio/gosoline/pkg/log"
)

type RefreshSettings struct {
	Enabled bool   `cfg:"enabled"`
	Cron    string `cfg:"cron"`
}

func ReadRefreshSettings(config cfg.Config) (*RefreshSettings, error) {
	settings := &RefreshSettings{}
	if err := config.UnmarshalKey("refresh", settings); err != nil {
		return nil, fmt.Errorf("could not unmarshal refresh settings: %w", err)
	}

	if !settings.Enabled {
		return settings, nil
	}

	if _, err := parseStandardCronSchedule(settings.Cron); err != nil {
		return nil, fmt.Errorf("invalid refresh cron expression: %w", err)
	}

	return settings, nil
}

func NewModuleRefresh(ctx context.Context, config cfg.Config, logger log.Logger) (kernel.Module, error) {
	logger = logger.WithChannel("refresh")

	var err error
	var service *ServiceRefresh
	var sqlClient sqlc.Client

	if service, err = NewServiceRefresh(ctx, config, logger); err != nil {
		return nil, fmt.Errorf("could not create refresh service: %w", err)
	}

	if sqlClient, err = sqlc.ProvideClient(ctx, config, logger, "default"); err != nil {
		return nil, fmt.Errorf("could not create sqlc client: %w", err)
	}

	var settings *RefreshSettings
	if settings, err = ReadRefreshSettings(config); err != nil {
		return nil, fmt.Errorf("could not read refresh settings: %w", err)
	}

	return &ModuleRefresh{
		logger:    logger,
		service:   service,
		sqlClient: sqlClient,
		settings:  settings,
	}, nil
}

type ModuleRefresh struct {
	kernel.ServiceStage
	kernel.BackgroundModule

	logger    log.Logger
	service   *ServiceRefresh
	sqlClient sqlc.Client
	settings  *RefreshSettings
}

func (m *ModuleRefresh) Run(ctx context.Context) error {
	if !m.settings.Enabled {
		return nil
	}

	return runCronLoop(ctx, m.logger, "table refresh", m.settings.Cron, m.runRefreshCycle)
}

func (m *ModuleRefresh) runRefreshCycle(ctx context.Context) {
	m.logger.Info(ctx, "starting scheduled table refresh")

	var err error
	var databases []CatalogDatabase
	if databases, err = m.service.iceberg.ListDatabases(ctx); err != nil {
		m.logger.Error(ctx, "failed scheduled table refresh: could not list databases: %s", err)

		return
	}

	failures := 0
	for _, database := range databases {
		if ctx.Err() != nil {
			return
		}

		if database.Name == "" {
			failures++
			m.logger.Error(ctx, "failed scheduled table refresh: empty database name")

			continue
		}

		if err := m.sqlClient.WithTx(ctx, func(cttx sqlc.Tx) error {
			_, err := m.service.RefreshDatabase(cttx, database.Name)

			return err
		}); err != nil {
			failures++
			m.logger.Error(ctx, "failed scheduled table refresh for database %s: %s", database.Name, err)
		}
	}

	m.logger.Info(ctx, "finished scheduled table refresh for %d databases with %d failures", len(databases), failures)
}
