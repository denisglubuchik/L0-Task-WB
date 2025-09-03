package services

import (
	"errors"
	"orders-service/internal/models"
	"orders-service/internal/repositories"

	"go.uber.org/zap"
)

type OrderService struct {
	logger *zap.SugaredLogger
	repo   *repositories.OrderRepository
}

func NewOrderService(logger *zap.SugaredLogger, repo *repositories.OrderRepository) *OrderService {
	return &OrderService{logger: logger, repo: repo}
}

func (s *OrderService) CreateOrder(order *models.Order) error {
	if err := validateOrder(order); err != nil {
		s.logger.Warnw("invalid order", "error", err)
		return err
	}
	return s.repo.Insert(order)
}

func (s *OrderService) GetOrderByID(id string) (*models.Order, error) {
	return s.repo.GetByID(id)
}

func (s *OrderService) GetOrders(limit, offset int) ([]*models.Order, error) {
	return s.repo.GetAll(limit, offset)
}

func (s *OrderService) GetCache() ([]string, error) { return s.repo.ListCache() }

func validateOrder(order *models.Order) error {
	if order.OrderUID == "" {
		return errors.New("order_uid is required")
	}
	if order.TrackNumber == "" {
		return errors.New("track_number is required")
	}
	if len(order.Items) == 0 {
		return errors.New("items is required")
	}

	if order.Payment.Amount < 0 {
		return errors.New("payment amount must be >= 0")
	}

	for _, item := range order.Items {
		if item.Name == "" {
			return errors.New("item name is required")
		}
		if item.Price < 0 {
			return errors.New("item price must be >= 0")
		}
		if item.TotalPrice < 0 {
			return errors.New("item total_price must be >= 0")
		}
	}

	return nil
}
