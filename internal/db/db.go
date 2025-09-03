package db

import (
	"context"

	"github.com/jackc/pgx/v5/pgxpool"
)

func NewDB(url string) (*pgxpool.Pool, error) {
	pool, err := pgxpool.New(context.Background(), url)
	if err != nil {
		return nil, err
	}

	return pool, nil
}

func InitTables(pool *pgxpool.Pool) error {
	ctx := context.Background()
	_, err := pool.Exec(ctx, `
		CREATE TABLE IF NOT EXISTS orders (
			order_uid TEXT PRIMARY KEY,
			track_number TEXT,
			entry TEXT,
			locale TEXT,
			internal_signature TEXT,
			customer_id TEXT,
			delivery_service TEXT,
			shard_key TEXT,
			sm_id INT,
			date_created TIMESTAMP,
			oof_shard TEXT
		)
	`)
	if err != nil {
		return err
	}

	_, err = pool.Exec(ctx, `
		CREATE TABLE IF NOT EXISTS deliveries (
			order_uid TEXT REFERENCES orders(order_uid) ON DELETE CASCADE,
			name TEXT,
			phone TEXT,
			zip TEXT,
			city TEXT,
			address TEXT,
			region TEXT,
			email TEXT
		)
	`)
	if err != nil {
		return err
	}

	_, err = pool.Exec(ctx, `
		CREATE TABLE IF NOT EXISTS payments (
			order_uid TEXT REFERENCES orders(order_uid) ON DELETE CASCADE,
			transaction TEXT,
			request_id TEXT,
			currency TEXT,
			provider TEXT,
			amount NUMERIC,
			payment_dt BIGINT,
			bank TEXT,
			delivery_cost NUMERIC,
			goods_total NUMERIC,
			custom_fee NUMERIC
		)
	`)
	if err != nil {
		return err
	}

	_, err = pool.Exec(ctx, `
		CREATE TABLE IF NOT EXISTS items (
			order_uid TEXT REFERENCES orders(order_uid) ON DELETE CASCADE,
			chrt_id BIGINT,
			track_number TEXT,
			price NUMERIC,
			rid TEXT,
			name TEXT,
			sale NUMERIC,
			size TEXT,
			total_price NUMERIC,
			nm_id BIGINT,
			brand text,
			status INT
		)
	`)
	if err != nil {
		return err
	}
	return nil
}
