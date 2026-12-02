package gateway

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

type Store struct{ pool *pgxpool.Pool }

func OpenStore(ctx context.Context, dsn string) (*Store, error) {
	if dsn == "" {
		return nil, fmt.Errorf("DATABASE_URL is required")
	}
	c, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		return nil, fmt.Errorf("invalid DATABASE_URL (check PostgreSQL connection syntax)")
	}
	c.MaxConns = 4
	c.ConnConfig.ConnectTimeout = 3 * time.Second
	pool, err := pgxpool.NewWithConfig(ctx, c)
	if err != nil {
		return nil, fmt.Errorf("create PostgreSQL pool: %w", err)
	}
	return &Store{pool}, nil
}

func (s *Store) Close()                         { s.pool.Close() }
func (s *Store) Ping(ctx context.Context) error { return s.pool.Ping(ctx) }

func (s *Store) Save(ctx context.Context, r Record) error {
	b, err := json.Marshal(r)
	if err != nil {
		return err
	}
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	_, err = tx.Exec(ctx, `INSERT INTO llm_usage_logs
 (request_id,run_id,alias,model,config_version,outcome,http_status,duration_ms,created_at,record)
 VALUES($1,NULLIF($2,''),$3,$4,$5,$6,$7,$8,$9,$10)`, r.ID, r.RunID, r.Alias, r.Model, r.ConfigVersion, r.Outcome, r.Status, r.DurationMS, r.CreatedAt, b)
	if err != nil {
		return err
	}
	for _, a := range r.Attempts {
		_, err = tx.Exec(ctx, `INSERT INTO llm_attempt_logs
 (request_id,attempt_no,channel,input_tokens,output_tokens,cached_input_tokens,cost,currency,usage_source,billing_basis,outcome)
 VALUES($1,$2,$3,$4,$5,$6,$7::text::numeric,NULLIF($8,''),$9,$10,$11)`, r.ID, a.Number, a.Channel, a.Usage.Input, a.Usage.Output, a.Usage.Cached, a.Usage.Cost, a.Pricing.Currency, a.Usage.Source, a.Pricing.Basis, a.Outcome)
		if err != nil {
			return err
		}
	}
	return tx.Commit(ctx)
}

func (s *Store) Request(ctx context.Context, id string) (json.RawMessage, error) {
	var raw []byte
	err := s.pool.QueryRow(ctx, `SELECT record FROM llm_usage_logs WHERE request_id=$1`, id).Scan(&raw)
	return raw, err
}

type Summary struct {
	Currency      string `json:"currency"`
	Requests      int64  `json:"requests"`
	Attempts      int64  `json:"attempts"`
	Input         *int64 `json:"input_tokens"`
	Output        *int64 `json:"output_tokens"`
	ConfirmedCost string `json:"confirmed_cost"`
	UnknownUsage  int64  `json:"unknown_usage_attempts"`
	UnknownCost   int64  `json:"unknown_cost_attempts"`
	Subscription  int64  `json:"subscription_attempts"`
}

func (s *Store) CountRequests(ctx context.Context, from, to time.Time, model, channel, run string) (int64, error) {
	var count int64
	err := s.pool.QueryRow(ctx, `SELECT count(*) FROM llm_usage_logs r
 WHERE r.created_at >= $1 AND r.created_at < $2
 AND ($3='' OR r.alias=$3) AND ($5='' OR r.run_id=$5)
 AND ($4='' OR EXISTS (SELECT 1 FROM llm_attempt_logs a WHERE a.request_id=r.request_id AND a.channel=$4))`, from, to, model, channel, run).Scan(&count)
	return count, err
}

func (s *Store) Summarize(ctx context.Context, from, to time.Time, model, channel, run string) ([]Summary, error) {
	rows, err := s.pool.Query(ctx, `SELECT COALESCE(a.currency,''),count(DISTINCT r.request_id),count(*),
 sum(a.input_tokens)::bigint,sum(a.output_tokens)::bigint,COALESCE(sum(a.cost),0)::text,
 count(*) FILTER (WHERE a.usage_source='unknown'),count(*) FILTER (WHERE a.cost IS NULL),
 count(*) FILTER (WHERE a.billing_basis='subscription')
 FROM llm_usage_logs r JOIN llm_attempt_logs a USING(request_id)
 WHERE r.created_at >= $1 AND r.created_at < $2
 AND ($3='' OR r.alias=$3) AND ($4='' OR a.channel=$4) AND ($5='' OR r.run_id=$5)
 GROUP BY a.currency ORDER BY a.currency NULLS FIRST`, from, to, model, channel, run)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	result := []Summary{}
	for rows.Next() {
		var item Summary
		if err := rows.Scan(&item.Currency, &item.Requests, &item.Attempts, &item.Input, &item.Output, &item.ConfirmedCost, &item.UnknownUsage, &item.UnknownCost, &item.Subscription); err != nil {
			return nil, err
		}
		result = append(result, item)
	}
	return result, rows.Err()
}
