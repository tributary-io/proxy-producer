package db

import (
	"database/sql"
	"fmt"
	"log/slog"

	_ "github.com/lib/pq"
)

type DB struct {
	Conn *sql.DB
}

func New(connString string) (*DB, error) {
	conn, err := sql.Open("postgres", connString)
	if err != nil {
		return nil, fmt.Errorf("failed to open database: %w", err)
	}

	if err := conn.Ping(); err != nil {
		return nil, fmt.Errorf("failed to ping database: %w", err)
	}

	slog.Info("Database connection established")
	return &DB{Conn: conn}, nil
}

// NewWithConn creates a new DB instance using an existing connection
func NewWithConn(conn *sql.DB) *DB {
	return &DB{Conn: conn}
}

func (d *DB) Close() error {
	return d.Conn.Close()
}
