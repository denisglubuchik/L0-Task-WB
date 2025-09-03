package repositories

import (
	"context"
	"encoding/json"
	"orders-service/internal/cache"
	"orders-service/internal/models"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"go.uber.org/zap"
)

type OrderRepository struct {
	logger *zap.SugaredLogger
	pool   *pgxpool.Pool
	cache  *cache.LRUCache
}

func NewOrderRepository(logger *zap.SugaredLogger, pool *pgxpool.Pool, cache *cache.LRUCache) *OrderRepository {
	return &OrderRepository{logger: logger, pool: pool, cache: cache}
}

func (repo *OrderRepository) Insert(order *models.Order) error {
	ctx := context.Background()
	tx, err := repo.pool.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		repo.logger.Errorf("Failed to begin transaction: %v", err)
		return err
	}
	_, err = tx.Exec(ctx, `
		INSERT INTO orders (
			order_uid, track_number, entry,
			locale, internal_signature, customer_id,
			delivery_service, shard_key, sm_id,
			date_created, oof_shard
		) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11)
	`,
		order.OrderUID,
		order.TrackNumber,
		order.Entry,
		order.Locale,
		order.InternalSignature,
		order.CustomerID,
		order.DeliveryService,
		order.Shardkey,
		order.SmID,
		order.DateCreated,
		order.OofShard,
	)
	if err != nil {
		tx.Rollback(ctx)
		return err
	}

	_, err = tx.Exec(ctx, `
		INSERT INTO deliveries (
			order_uid, name, phone, zip, city,
			address, region, email
		) VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
	`,
		order.OrderUID,
		order.Delivery.Name,
		order.Delivery.Phone,
		order.Delivery.Zip,
		order.Delivery.City,
		order.Delivery.Address,
		order.Delivery.Region,
		order.Delivery.Email,
	)
	if err != nil {
		tx.Rollback(ctx)
		return err
	}

	_, err = tx.Exec(ctx, `
		INSERT INTO payments (
			order_uid, transaction, request_id,
			currency, provider, amount,
			payment_dt, bank, delivery_cost,
			goods_total, custom_fee
		) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11)
	`,
		order.OrderUID,
		order.Payment.Transaction,
		order.Payment.RequestID,
		order.Payment.Currency,
		order.Payment.Provider,
		order.Payment.Amount,
		order.Payment.PaymentDt,
		order.Payment.Bank,
		order.Payment.DeliveryCost,
		order.Payment.GoodsTotal,
		order.Payment.CustomFee,
	)
	if err != nil {
		tx.Rollback(ctx)
		return err
	}
	for _, item := range order.Items {
		_, err = tx.Exec(ctx, `
			INSERT INTO items (
				order_uid, chrt_id, track_number,
				price, rid, name, sale, size,
				total_price, nm_id, brand, status
			) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12)
			`,
			order.OrderUID,
			item.ChrtID,
			item.TrackNumber,
			item.Price,
			item.Rid,
			item.Name,
			item.Sale,
			item.Size,
			item.TotalPrice,
			item.NmID,
			item.Brand,
			item.Status,
		)
		if err != nil {
			tx.Rollback(ctx)
			return err
		}
	}
	if err := tx.Commit(ctx); err != nil {
		repo.logger.Errorw("Failed to commit transaction", "error", err, "order_uid", order.OrderUID)
		return err
	}
	repo.cache.Add(order.OrderUID, order)
	repo.logger.Infow("Order added to cache", "order_uid", order.OrderUID)
	return nil
}

func (repo *OrderRepository) GetByID(id string) (*models.Order, error) {
	ctx := context.Background()
	cached, ok := repo.cache.Get(id)
	if ok {
		return cached.(*models.Order), nil
	}

	var o models.Order
	err := repo.pool.QueryRow(ctx,
		`SELECT order_uid, track_number, entry, locale,
       		 internal_signature, customer_id, delivery_service,
       		 shard_key, sm_id, date_created, oof_shard
			 FROM orders WHERE order_uid = $1`, id,
	).Scan(
		&o.OrderUID,
		&o.TrackNumber,
		&o.Entry,
		&o.Locale,
		&o.InternalSignature,
		&o.CustomerID,
		&o.DeliveryService,
		&o.Shardkey,
		&o.SmID,
		&o.DateCreated,
		&o.OofShard,
	)
	if err != nil {
		if err == pgx.ErrNoRows {
			return nil, nil // Order not found
		}
		return nil, err
	}

	var d models.Delivery
	err = repo.pool.QueryRow(ctx,
		`SELECT name, phone, zip, city, address, region, email
		FROM deliveries WHERE order_uid=$1`, id,
	).Scan(
		&d.Name,
		&d.Phone,
		&d.Zip,
		&d.City,
		&d.Address,
		&d.Region,
		&d.Email,
	)
	if err != nil && err != pgx.ErrNoRows {
		return nil, err
	}
	o.Delivery = d

	var p models.Payment
	err = repo.pool.QueryRow(ctx,
		`SELECT transaction, request_id, currency, provider,
    		 amount, payment_dt, bank, delivery_cost, goods_total, custom_fee
			 FROM payments WHERE order_uid=$1`, id,
	).Scan(
		&p.Transaction,
		&p.RequestID,
		&p.Currency,
		&p.Provider,
		&p.Amount,
		&p.PaymentDt,
		&p.Bank,
		&p.DeliveryCost,
		&p.GoodsTotal,
		&p.CustomFee,
	)
	if err != nil && err != pgx.ErrNoRows {
		return nil, err
	}
	o.Payment = p

	rows, err := repo.pool.Query(ctx,
		`SELECT chrt_id, track_number, price, rid, name, sale, 
    		 size, total_price, nm_id, brand, status
		 	 FROM items WHERE order_uid=$1`, id,
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var items []models.Item
	for rows.Next() {
		var i models.Item
		if err := rows.Scan(
			&i.ChrtID, &i.TrackNumber, &i.Price, &i.Rid,
			&i.Name, &i.Sale, &i.Size, &i.TotalPrice,
			&i.NmID, &i.Brand, &i.Status,
		); err != nil {
			return nil, err
		}
		items = append(items, i)
	}
	o.Items = items

	repo.cache.Add(id, &o)
	return &o, nil
}

func (repo *OrderRepository) GetAll(limit, offset int) ([]*models.Order, error) {
	ctx := context.Background()
	var orders []*models.Order

	rows, err := repo.pool.Query(ctx,
		`WITH items_agg AS (
				SELECT order_uid, json_agg(i.*) AS items
				FROM items i
				GROUP BY order_uid
			)
			SELECT 
				o.*,
				row_to_json(d.*) AS delivery,
				row_to_json(p.*) AS payment,
				ia.items
				FROM orders o
				JOIN deliveries d ON o.order_uid = d.order_uid
				JOIN payments p ON p.order_uid = o.order_uid
				JOIN items_agg ia ON ia.order_uid = o.order_uid
				ORDER BY o.date_created DESC
				LIMIT $1 OFFSET $2`,
		limit,
		offset,
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	for rows.Next() {
		var (
			o            models.Order
			deliveryJSON json.RawMessage
			paymentJSON  json.RawMessage
			itemsJSON    json.RawMessage
		)
		if err := rows.Scan(
			&o.OrderUID,
			&o.TrackNumber,
			&o.Entry,
			&o.Locale,
			&o.InternalSignature,
			&o.CustomerID,
			&o.DeliveryService,
			&o.Shardkey,
			&o.SmID,
			&o.DateCreated,
			&o.OofShard,
			&deliveryJSON,
			&paymentJSON,
			&itemsJSON,
		); err != nil {
			return nil, err
		}
		if err := json.Unmarshal(deliveryJSON, &o.Delivery); err != nil {
			return nil, err
		}
		if err := json.Unmarshal(paymentJSON, &o.Payment); err != nil {
			return nil, err
		}
		if err := json.Unmarshal(itemsJSON, &o.Items); err != nil {
			return nil, err
		}
		orders = append(orders, &o)
	}
	return orders, nil
}

func (repo *OrderRepository) ListCache() ([]string, error) {
	return repo.cache.List()
}

func (repo *OrderRepository) Warm(size int) error {
	repo.logger.Infof("Warming cache, size: %v", size)
	orders, err := repo.GetAll(size, 0)
	if err != nil {
		return err
	}
	for _, order := range orders {
		repo.cache.Add(order.OrderUID, order)
	}
	repo.logger.Info("Cache warmed successfully")
	return nil
}
