package repository

import (
	"testing"
	"time"

	mysqldriver "github.com/go-sql-driver/mysql"
)

func TestValidateMySQLDSNRejectsEmptyValue(t *testing.T) {
	err := validateMySQLDSN("")
	if err == nil {
		t.Fatal("expected an error for an empty MySQL DSN")
	}
}

func TestNormalizeMySQLDSNForcesUTCAndParseTime(t *testing.T) {
	got, err := normalizeMySQLDSN("root:secret@tcp(127.0.0.1:3306)/gorelay?charset=utf8mb4&parseTime=False&loc=Local")
	if err != nil {
		t.Fatalf("normalizeMySQLDSN failed: %v", err)
	}
	cfg, err := mysqldriver.ParseDSN(got)
	if err != nil {
		t.Fatalf("ParseDSN failed: %v", err)
	}
	if !cfg.ParseTime || cfg.Loc != time.UTC {
		t.Fatalf("expected parseTime=true and loc=UTC, got parseTime=%v loc=%v (%s)", cfg.ParseTime, cfg.Loc, got)
	}
	if cfg.Timeout != 3*time.Second || cfg.ReadTimeout != 10*time.Second || cfg.WriteTimeout != 10*time.Second {
		t.Fatalf("unexpected default timeouts: %+v", cfg)
	}
}
