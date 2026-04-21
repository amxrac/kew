package db

import (
	"fmt"

	"gorm.io/gorm"
)

type DB struct {
	conn *gorm.DB
}

func NewDB(conn *gorm.DB) *DB {
	return &DB{conn: conn}
}

func (d *DB) Migrate(models ...interface{}) error {
	if err := d.conn.AutoMigrate(models...); err != nil {
		return fmt.Errorf("db migration error: %w", err)
	}
	return nil
}

func (db *DB) CloseDB() error {
	sqlDB, err := db.conn.DB()
	if err != nil {
		return fmt.Errorf("db close error: %w", err)
	}
	return sqlDB.Close()
}
