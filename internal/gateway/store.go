package gateway

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

type usageStore interface {
	Ping(context.Context) error
	Save(context.Context, Record) error
	Request(context.Context, string, string) (json.RawMessage, error)
	Summarize(context.Context, *time.Time, *time.Time, string, string, string, string) (Totals, error)
}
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

func (s *Store) Close() { s.pool.Close() }
func (s *Store) Ping(ctx context.Context) error {
	var version int
	if err := s.pool.QueryRow(ctx, "SELECT version FROM gateway_schema_versions WHERE version=3").Scan(&version); err != nil {
		return fmt.Errorf("usage schema requires migration 003: %w", err)
	}
	// Resolve the columns used by both the write and read paths even if a version
	// marker survived an interrupted manual schema change.
	_, err := s.pool.Exec(ctx, `SELECT r.request_id,r.run_id,r.alias,r.model,r.config_version,r.outcome,r.http_status,
 r.duration_ms,r.created_at,r.record,r.application_id,r.key_id,r.protocol,a.attempt_no,a.channel,
 a.input_tokens,a.output_tokens,a.cached_input_tokens,a.cost,a.currency,a.usage_source,a.billing_basis,
 a.outcome,a.execution_state,a.details FROM llm_usage_logs r JOIN llm_attempt_logs a USING(request_id) LIMIT 0`)
	return err
}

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
 (request_id,run_id,alias,model,config_version,outcome,http_status,duration_ms,created_at,record,application_id,key_id,protocol)
 VALUES($1,NULLIF($2,''),$3,$4,$5,$6,$7,$8,$9,jsonb_set($10::jsonb,'{run_id}',COALESCE(to_jsonb(NULLIF($2::text,'')),'null'::jsonb)),COALESCE(NULLIF($11,''),'legacy_unattributed'),NULLIF($12,''),NULLIF($13,''))`, r.ID, r.RunID, r.Alias, r.Model, r.ConfigVersion, r.Outcome, r.Status, r.DurationMS, r.CreatedAt, b, r.Application, r.Key, r.Protocol)
	if err != nil {
		return err
	}
	for _, a := range r.Attempts {
		_, err = tx.Exec(ctx, `INSERT INTO llm_attempt_logs
 (request_id,attempt_no,channel,input_tokens,output_tokens,cached_input_tokens,cost,currency,usage_source,billing_basis,outcome,execution_state,details)
 VALUES($1,$2,$3,$4,$5,$6,$7::text::numeric,NULLIF($8,''),$9,$10,$11,$12,$13)`, r.ID, a.Number, a.Channel, a.Usage.Input, a.Usage.Output, a.Usage.Cached, a.Usage.Cost, a.Pricing.Currency, a.Usage.Source, a.Pricing.Basis, a.Outcome, a.Execution, a)
		if err != nil {
			return err
		}
	}
	return tx.Commit(ctx)
}

func (s *Store) Request(ctx context.Context, id, application string) (json.RawMessage, error) {
	var raw []byte
	err := s.pool.QueryRow(ctx, `SELECT record || jsonb_build_object('request_id',request_id,'application_id',application_id,'key_id',key_id,'protocol',protocol,'run_id',run_id)
 FROM llm_usage_logs WHERE request_id=$1 AND ($2='' OR application_id=$2)`, id, application).Scan(&raw)
	return raw, err
}

type Summary struct {
	Basis          string       `json:"billing_basis"`
	NotSent        int64        `json:"not_sent_attempts"`
	Currency       *string      `json:"currency"`
	Requests       int64        `json:"requests"`
	Attempts       int64        `json:"attempts"`
	Input          *json.Number `json:"input_tokens"`
	Output         *json.Number `json:"output_tokens"`
	CalculatedCost *string      `json:"calculated_cost"`
	UnknownUsage   int64        `json:"unknown_usage_attempts"`
	UnknownCost    int64        `json:"unknown_cost_attempts"`
	Subscription   int64        `json:"subscription_attempts"`
}

type Totals struct {
	Requests     int64     `json:"requests"`
	Attempts     int64     `json:"attempts"`
	ZeroAttempts int64     `json:"zero_attempt_requests"`
	Groups       []Summary `json:"currencies"`
}

func (s *Store) Summarize(ctx context.Context, from, to *time.Time, model, channel, run, application string) (Totals, error) {
	// The single statement supplies one MVCC snapshot for parents and attempts.
	var result Totals
	var groups []byte
	err := s.pool.QueryRow(ctx, `WITH selected AS (
 SELECT r.request_id FROM llm_usage_logs r WHERE ($1::timestamptz IS NULL OR r.created_at >= $1)
 AND ($2::timestamptz IS NULL OR r.created_at < $2)
 AND ($6='' OR r.application_id=$6) AND ($3='' OR r.alias=$3) AND ($5='' OR r.run_id=$5)
 AND ($4='' OR EXISTS(SELECT 1 FROM llm_attempt_logs a WHERE a.request_id=r.request_id AND a.channel=$4))
 ), groups AS (
 SELECT a.billing_basis,a.currency,count(DISTINCT a.request_id) AS requests,count(*) AS attempts,
 sum(a.input_tokens) AS input_tokens,sum(a.output_tokens) AS output_tokens,sum(a.cost)::text AS calculated_cost,
 count(*) FILTER(WHERE a.usage_source='unknown') AS unknown_usage_attempts,
 count(*) FILTER(WHERE a.cost IS NULL AND a.billing_basis <> 'subscription' AND a.execution_state IS DISTINCT FROM 'not_sent') AS unknown_cost_attempts,
 count(*) FILTER(WHERE a.billing_basis='subscription') AS subscription_attempts,
 count(*) FILTER(WHERE a.execution_state='not_sent') AS not_sent_attempts
 FROM selected JOIN llm_attempt_logs a USING(request_id) WHERE ($4='' OR a.channel=$4) GROUP BY a.billing_basis,a.currency
 )
 SELECT (SELECT count(*) FROM selected),
 (SELECT count(*) FROM selected r WHERE NOT EXISTS (SELECT 1 FROM llm_attempt_logs a WHERE a.request_id=r.request_id)),
 COALESCE(jsonb_agg(to_jsonb(groups) ORDER BY billing_basis,currency),'[]'::jsonb) FROM groups`, from, to, model, channel, run, application).Scan(&result.Requests, &result.ZeroAttempts, &groups)
	if err != nil {
		return result, err
	}
	if err := json.Unmarshal(groups, &result.Groups); err != nil {
		return result, err
	}
	for _, g := range result.Groups {
		result.Attempts += g.Attempts
	}
	return result, nil
}
