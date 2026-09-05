package server

import (
	"context"
	"testing"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestTryAcquireAdvisoryLockOnConn(t *testing.T) {
	t.Parallel()

	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	defer db.Close()

	ctx := context.Background()
	conn, err := db.Conn(ctx)
	require.NoError(t, err)
	defer conn.Close()

	s := &Server{}

	t.Run("Lock acquired successfully", func(t *testing.T) {
		mock.ExpectQuery(`SELECT pg_try_advisory_lock\(\$1\)`).
			WithArgs(cleanupLockID).
			WillReturnRows(sqlmock.NewRows([]string{"acquired"}).AddRow(true))

		acquired, err := s.tryAcquireAdvisoryLockOnConn(ctx, conn, cleanupLockID)
		require.NoError(t, err)
		assert.True(t, acquired)
	})

	t.Run("Lock not acquired", func(t *testing.T) {
		mock.ExpectQuery(`SELECT pg_try_advisory_lock\(\$1\)`).
			WithArgs(cleanupLockID).
			WillReturnRows(sqlmock.NewRows([]string{"acquired"}).AddRow(false))

		acquired, err := s.tryAcquireAdvisoryLockOnConn(ctx, conn, cleanupLockID)
		require.NoError(t, err)
		assert.False(t, acquired)
	})
}

func TestReleaseAdvisoryLockOnConn(t *testing.T) {
	t.Parallel()

	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	defer db.Close()

	ctx := context.Background()
	conn, err := db.Conn(ctx)
	require.NoError(t, err)
	defer conn.Close()

	s := &Server{}

	t.Run("Lock released successfully", func(t *testing.T) {
		mock.ExpectQuery(`SELECT pg_advisory_unlock\(\$1\)`).
			WithArgs(cleanupLockID).
			WillReturnRows(sqlmock.NewRows([]string{"unlocked"}).AddRow(true))

		s.releaseAdvisoryLockOnConn(ctx, conn, cleanupLockID)
		require.NoError(t, mock.ExpectationsWereMet())
	})

	t.Run("Lock release returns false when not held", func(t *testing.T) {
		mock.ExpectQuery(`SELECT pg_advisory_unlock\(\$1\)`).
			WithArgs(cleanupLockID).
			WillReturnRows(sqlmock.NewRows([]string{"unlocked"}).AddRow(false))

		s.releaseAdvisoryLockOnConn(ctx, conn, cleanupLockID)
		require.NoError(t, mock.ExpectationsWereMet())
	})
}
