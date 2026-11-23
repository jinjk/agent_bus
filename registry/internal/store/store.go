package store

import (
	"context"
	"encoding/json"
	"fmt"
	"github.com/jackc/pgx/v5"
)

func One(ctx context.Context, tx pgx.Tx, q string, args ...any) (map[string]any, error) {
	var b []byte
	e := tx.QueryRow(ctx, q, args...).Scan(&b)
	if e != nil {
		return nil, e
	}
	var m map[string]any
	e = json.Unmarshal(b, &m)
	return m, e
}
func Many(ctx context.Context, tx pgx.Tx, q string, args ...any) ([]map[string]any, error) {
	rows, e := tx.Query(ctx, q, args...)
	if e != nil {
		return nil, e
	}
	defer rows.Close()
	out := []map[string]any{}
	for rows.Next() {
		var b []byte
		if e = rows.Scan(&b); e != nil {
			return nil, e
		}
		var m map[string]any
		if e = json.Unmarshal(b, &m); e != nil {
			return nil, e
		}
		out = append(out, m)
	}
	return out, rows.Err()
}
func ID(ctx context.Context, tx pgx.Tx, p, prefix string) (string, error) {
	var n int64
	e := tx.QueryRow(ctx, `INSERT INTO counters(project_id,prefix,seq) VALUES($1,$2,1) ON CONFLICT(project_id,prefix) DO UPDATE SET seq=counters.seq+1 RETURNING seq`, p, prefix).Scan(&n)
	return fmt.Sprintf("%s%d", prefix, n), e
}
