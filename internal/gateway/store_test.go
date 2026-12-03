//go:build integration

package gateway

import (
	"bytes"
	"context"
	"fmt"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgproto3"
	"github.com/jackc/pgx/v5/pgxpool"
	"go_gateway/migrations"
	"io"
	"log/slog"
	"os"
	"testing"
	"time"
)

// Use an explicitly supplied disposable database. Each run owns only its new schema.
func TestPostgresSnapshotAndRollback(t *testing.T) {
	dsn := os.Getenv("TEST_DATABASE_URL")
	if dsn == "" {
		t.Fatal("set TEST_DATABASE_URL to a disposable PostgreSQL database")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	db, err := pgx.Connect(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close(ctx)
	schema := "gg_test_" + requestID()
	if _, err = db.Exec(ctx, "CREATE SCHEMA "+schema); err != nil {
		t.Fatal(err)
	}
	defer func() {
		if _, err := db.Exec(ctx, "DROP SCHEMA "+schema+" CASCADE"); err != nil {
			t.Error(err)
		}
	}()
	if _, err = db.Exec(ctx, "SET search_path TO "+schema); err != nil {
		t.Fatal(err)
	}
	if _, err = db.Exec(ctx, migrations.Schema); err != nil {
		t.Fatal(err)
	}
	if _, err = db.Exec(ctx, `INSERT INTO llm_usage_logs VALUES('legacy','run','m','m','old','completed',200,5,now()-interval '3 days','{}');
 INSERT INTO llm_attempt_logs (request_id,attempt_no,channel,usage_source,billing_basis,outcome) VALUES('legacy',1,'a','unknown','subscription','completed')`); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if _, err = db.Exec(ctx, migrations.All()); err != nil {
			t.Fatal(err)
		}
	}
	// Configure the pool before opening connections, including concurrent writers.
	cfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		t.Fatal(err)
	}
	cfg.ConnConfig.RuntimeParams["search_path"] = schema
	isolated, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	s := &Store{isolated}
	defer s.Close()
	if err = s.Ping(ctx); err != nil {
		t.Fatal(err)
	}
	legacy, err := s.Request(ctx, "legacy", "legacy_unattributed")
	if err != nil || !bytes.Contains(legacy, []byte("legacy_unattributed")) {
		t.Fatalf("missing historical attribution %s %v", legacy, err)
	}
	r := Record{Application: "app-a", ID: "next", RunID: "run", CreatedAt: time.Now(), Alias: "m", Attempts: []Attempt{{Number: 1, Channel: "a", Pricing: Pricing{Basis: "api", Currency: "CNY"}, Execution: "not_sent", Usage: Usage{Source: "not_billable"}}, {Number: 1, Channel: "b"}}}
	if err = s.Save(ctx, r); err == nil {
		t.Fatal("expected duplicate attempt rejection")
	}
	if _, err = s.Request(ctx, r.ID, ""); err != pgx.ErrNoRows {
		t.Fatalf("partial parent survived: %v", err)
	}
	r.Attempts[1] = Attempt{Number: 2, Channel: "b", Pricing: Pricing{Basis: "api", Currency: "USD"}, Usage: Usage{Source: "provider", Cost: ptrString("1.234567891")}}
	if err = s.Save(ctx, r); err != nil {
		t.Fatal(err)
	}
	if err = s.Save(ctx, r); err == nil {
		t.Fatal("duplicate request accepted")
	}
	r.ID = "zero"
	r.Attempts = nil
	if err = s.Save(ctx, r); err != nil {
		t.Fatal(err)
	}
	sum, err := s.Summarize(ctx, nil, nil, "", "", "run", "")
	if err != nil {
		t.Fatal(err)
	}
	if sum.Requests != 3 || sum.ZeroAttempts != 1 || sum.Attempts != 3 || len(sum.Groups) != 3 || sum.Groups[0].NotSent != 1 || sum.Groups[1].CalculatedCost == nil || *sum.Groups[1].CalculatedCost != "1.234567891" || sum.Groups[2].UnknownCost != 0 || sum.Groups[2].Subscription != 1 {
		t.Fatalf("wrong aggregate %+v", sum)
	}
	if _, err = s.Request(ctx, "next", "app-b"); err != pgx.ErrNoRows {
		t.Fatalf("cross-app detail: %v", err)
	}
	for app, want := range map[string]int64{"app-a": 2, "app-b": 0, "legacy_unattributed": 1} {
		v, e := s.Summarize(ctx, nil, nil, "", "", "run", app)
		if e != nil || v.Requests != want {
			t.Fatalf("application %s: %+v %v", app, v, e)
		}
	}
	from := time.Now().Add(-24 * time.Hour)
	sum, err = s.Summarize(ctx, &from, nil, "", "", "run", "")
	if err != nil || sum.Requests != 2 {
		t.Fatalf("bounded run %+v %v", sum, err)
	}
	// Every concurrent insert contributes one request and one attempt to this filtered run.
	done := make(chan error, 1)
	go func() {
		for i := 0; i < 24; i++ {
			record := Record{ID: fmt.Sprint("writer", i), RunID: "concurrent", CreatedAt: time.Now(), Attempts: []Attempt{{Number: 1, Channel: "a", Pricing: Pricing{Basis: "subscription"}, Usage: Usage{Source: "unknown"}}}}
			if err := s.Save(ctx, record); err != nil {
				done <- err
				return
			}
		}
		done <- nil
	}()
	for i := 0; i < 24; i++ {
		view, err := s.Summarize(ctx, nil, nil, "", "", "concurrent", "")
		if err != nil || view.Requests != view.Attempts {
			t.Errorf("inconsistent snapshot: %+v %v", view, err)
			break
		}
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}

	// Lose the server's COMMIT acknowledgement after PostgreSQL completes it.
	// The failing caller must reconcile the stored request before replaying a write.
	lostCfg := cfg.Copy()
	lostCfg.ConnConfig.BuildFrontend = func(r io.Reader, w io.Writer) *pgproto3.Frontend { return pgproto3.NewFrontend(&dropCommitAck{r}, w) }
	lostPool, err := pgxpool.NewWithConfig(ctx, lostCfg)
	if err != nil {
		t.Fatal(err)
	}
	lost := &Store{lostPool}
	defer lost.Close()
	r.ID = "lost-ack"
	r.RunID = "recover"
	r.Attempts = []Attempt{{Number: 1, Channel: "b", Usage: Usage{Source: "provider", Cost: ptrString("0.000000001")}, Pricing: Pricing{Basis: "token", Currency: "USD"}}}
	if err := lost.Save(ctx, r); err == nil {
		t.Fatal("client incorrectly confirmed commit")
	}
	if _, err := s.Request(ctx, r.ID, r.Application); err != nil {
		t.Fatal("committed record missing", err)
	}
	if err := s.Save(ctx, r); err == nil {
		t.Fatal("duplicate accepted after uncertain commit")
	}
	view, err := s.Summarize(ctx, nil, nil, "", "", "recover", r.Application)
	if err != nil || view.Requests != 1 || view.Attempts != 1 || view.Groups[0].CalculatedCost == nil || *view.Groups[0].CalculatedCost != "0.000000001" {
		t.Fatal(view, err)
	}

	if _, err := db.Exec(ctx, "ALTER TABLE llm_attempt_logs DROP COLUMN details"); err != nil {
		t.Fatal(err)
	}
	cfgV2, err := LoadConfig("../../config.example.yaml")
	if err != nil {
		t.Fatal(err)
	}
	t.Setenv("DEMO_GATEWAY_KEY", "demo")
	t.Setenv("GATEWAY_ADMIN_READ_KEY", "ops")
	if _, err := NewServer(cfgV2, s, slog.Default()); err == nil {
		t.Fatal("accepted damaged schema with valid migration marker")
	}

}
func ptrString(v string) *string { return &v }

type dropCommitAck struct{ io.Reader }

func (r *dropCommitAck) Read(p []byte) (int, error) {
	n, err := r.Reader.Read(p)
	if bytes.Contains(p[:n], []byte("COMMIT\x00")) {
		return 0, io.ErrUnexpectedEOF
	}
	return n, err
}
