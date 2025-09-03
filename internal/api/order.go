package api

import (
	"net/http"
	"orders-service/internal/services"
	"strconv"

	_ "orders-service/docs"

	"github.com/gin-gonic/gin"
	swaggerFiles "github.com/swaggo/files"
	ginSwagger "github.com/swaggo/gin-swagger"
	"go.uber.org/zap"
)

type OrderHandler struct {
	logger  *zap.SugaredLogger
	service *services.OrderService
}

func NewOrderHandler(logger *zap.SugaredLogger, service *services.OrderService) *OrderHandler {
	return &OrderHandler{logger: logger, service: service}
}

func CORSMiddleware() gin.HandlerFunc {
	return gin.HandlerFunc(func(c *gin.Context) {
		c.Header("Access-Control-Allow-Origin", "*")
		c.Header("Access-Control-Allow-Credentials", "true")
		c.Header("Access-Control-Allow-Headers", "Content-Type, Content-Length, Accept-Encoding, X-CSRF-Token, Authorization, accept, origin, Cache-Control, X-Requested-With")
		c.Header("Access-Control-Allow-Methods", "POST, OPTIONS, GET, PUT, DELETE")

		if c.Request.Method == "OPTIONS" {
			c.AbortWithStatus(204)
			return
		}

		c.Next()
	})
}

func (h *OrderHandler) RegisterRoutes(router *gin.Engine) {
	router.Use(CORSMiddleware())
	router.Use(LoggerMiddleware(h.logger))

	router.GET("/swagger/*any", ginSwagger.WrapHandler(swaggerFiles.Handler))
	router.Static("/static", "./static")
	router.GET("/", func(c *gin.Context) {
		c.Redirect(http.StatusMovedPermanently, "/static/index.html")
	})

	router.GET("/health", h.healthCheck)
	router.GET("/orders", h.getOrders)
	router.GET("/orders/:id", h.getOrder)
	router.GET("/cache", h.getCache)
}

func (h *OrderHandler) healthCheck(c *gin.Context) {
	c.JSON(http.StatusOK, gin.H{
		"status":  "healthy",
		"service": "orders-service",
	})
}

// GetOrders godoc
// @Summary Get orders
// @Description Get orders with pagination
// @Tags orders
// @Accept  json
// @Produce  json
// @Param limit query int false "limit" default(10)
// @Param offset query int false "offset" default(0)
// @Success 200 {array} models.Order
// @Failure 404 {object} map[string]string "Orders not found"
// @Failure 500 {object} map[string]string "Server error"
// @Router /orders [get]
func (h *OrderHandler) getOrders(c *gin.Context) {
	limitStr := c.DefaultQuery("limit", "10")
	offsetStr := c.DefaultQuery("offset", "0")

	limit, _ := strconv.Atoi(limitStr)
	offset, _ := strconv.Atoi(offsetStr)

	orders, err := h.service.GetOrders(limit, offset)
	if err != nil {
		h.logger.Errorw("Failed to get orders", "error", err)
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}
	if orders == nil {
		h.logger.Infow("No orders found", "limit", limit, "offset", offset)
		c.JSON(http.StatusNotFound, gin.H{"error": "Orders not found"})
		return
	}
	c.JSON(http.StatusOK, orders)
}

// GetOrder godoc
// @Summary Get order by ID
// @Description Get orders by ID
// @Tags orders
// @Accept  json
// @Produce  json
// @Param id path string true "Order UID"
// @Success 200 {object} models.Order
// @Failure 404 {object} map[string]string "Order not found"
// @Failure 500 {object} map[string]string "Server error"
// @Router /orders/{id} [get]
func (h *OrderHandler) getOrder(c *gin.Context) {
	id := c.Param("id")
	order, err := h.service.GetOrderByID(id)
	if err != nil {
		h.logger.Errorw("Failed to get order", "id", id, "error", err)
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}
	if order == nil {
		h.logger.Infow("Order not found", "id", id)
		c.JSON(http.StatusNotFound, gin.H{"error": "Order not found"})
		return
	}
	c.JSON(http.StatusOK, order)
}

// GetCache godoc
// @Summary Get cache
// @Description Get cache items
// @Tags cache
// @Accept  json
// @Produce  json
// @Success 200 {object} map[string][]string
// @Failure 500 {object} map[string]string "Server error"
// @Router /cache [get]
func (h *OrderHandler) getCache(c *gin.Context) {
	keys, err := h.service.GetCache()
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}
	c.JSON(http.StatusOK, gin.H{"cache_keys": keys})
}
