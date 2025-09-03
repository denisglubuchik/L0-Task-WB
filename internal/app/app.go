package app

import (
	"context"
	"orders-service/config"
	"orders-service/internal/api"
	"orders-service/internal/cache"
	"orders-service/internal/db"
	"orders-service/internal/kafka"
	"orders-service/internal/repositories"
	"orders-service/internal/services"
	"os"
	"os/signal"
	"syscall"

	"github.com/gin-gonic/gin"
	"github.com/jackc/pgx/v5/pgxpool"
	"go.uber.org/zap"
)

type App struct {
	cfg            *config.Config
	db_pool        *pgxpool.Pool
	logger         *zap.SugaredLogger
	router         *gin.Engine
	order_consumer *kafka.KafkaConsumer
}

func NewApp() (*App, error) {
	cfg := config.Load()
	logger, _ := zap.NewDevelopment()
	sugar_logger := logger.Sugar()

	router := gin.Default()

	db_pool, err := db.NewDB(cfg.DatabaseURL())
	if err != nil {
		sugar_logger.Fatalf("Failed to connect to database: %v", err)
	}

	if err := db.InitTables(db_pool); err != nil {
		sugar_logger.Fatalf("Failed to initialize database tables: %v", err)
	}

	lru_cache, err := cache.NewLRU(sugar_logger, cfg.Cache.Size)
	if err != nil {
		sugar_logger.Fatalf("Failed to initialize LRU cache: %v", err)
	}

	repo := repositories.NewOrderRepository(sugar_logger, db_pool, lru_cache)
	if err := repo.Warm(cfg.Cache.Size); err != nil {
		sugar_logger.Fatalf("Failed to warm cache: %v", err)
	}

	service := services.NewOrderService(sugar_logger, repo)
	handler := api.NewOrderHandler(sugar_logger, service)

	handler.RegisterRoutes(router)

	order_handler := &kafka.OrderHandler{
		Logger:       sugar_logger,
		OrderService: service,
	}
	order_consumer, err := kafka.NewKafkaConsumer(cfg.Kafka.Brokers, "test-group", []string{cfg.Kafka.Topic}, order_handler)
	if err != nil {
		sugar_logger.Fatalf("Failed to create consumer: %v", err)
	}

	return &App{cfg: cfg, db_pool: db_pool, logger: sugar_logger, router: router, order_consumer: order_consumer}, nil
}

func (a *App) Run() error {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, os.Interrupt, syscall.SIGTERM)

	go func() {
		if err := a.order_consumer.Run(ctx); err != nil {
			a.logger.Errorf("Kafka consumer error: %v", err)
		}
	}()

	go func() {
		if err := a.router.Run(":8080"); err != nil {
			a.logger.Fatalf("Gin server error: %v", err)
		}
	}()

	a.logger.Info("App started 🚀")
	<-sigCh
	a.logger.Info("Shutting down gracefully...")
	a.order_consumer.Close()
	a.logger.Sync()
	a.db_pool.Close()

	return nil
}
