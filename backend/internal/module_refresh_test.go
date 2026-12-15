package internal

import (
	"context"
	"errors"
	"testing"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/gosoline-project/sqlc"
	"github.com/jmoiron/sqlx"
	"github.com/justtrackio/gosoline/pkg/exec"
	"github.com/justtrackio/gosoline/pkg/log"
	"github.com/stretchr/testify/require"
)

type refreshCatalog struct {
	icebergRefresher
}

func (refreshCatalog) ListDatabases(context.Context) ([]CatalogDatabase, error) {
	return []CatalogDatabase{{Name: "first"}, {Name: "missing"}, {Name: ""}, {Name: "last"}}, nil
}

func (refreshCatalog) ListTables(_ context.Context, database string) ([]CatalogTable, error) {
	if database == "missing" {
		return nil, errors.New("namespace not found")
	}

	return nil, nil
}

func TestScheduledRefreshIsolatesMissingDatabase(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	logger := log.NewLogger()
	client := sqlc.NewClientWithInterfaces(logger, sqlx.NewDb(db, "sqlmock"), exec.NewDefaultExecutor(), sqlc.DefaultConfig())
	service := &ServiceRefresh{logger: logger, iceberg: refreshCatalog{}, sqlClient: client}
	module := &ModuleRefresh{logger: logger, service: service, sqlClient: client}

	expectRefresh := func(database string) {
		mock.ExpectBegin()
		mock.ExpectQuery("SELECT").WithArgs(database).WillReturnRows(sqlmock.NewRows([]string{"database", "name"}))
		mock.ExpectCommit()
	}
	expectRefresh("first")
	mock.ExpectBegin()
	mock.ExpectRollback()
	expectRefresh("last")
	mock.ExpectClose()

	module.runRefreshCycle(t.Context())

	require.NoError(t, client.Close())
	require.NoError(t, mock.ExpectationsWereMet())
}
