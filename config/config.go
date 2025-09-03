package config

import (
	"os"
	"strconv"
)

type Config struct {
	Database DatabaseConfig
	Cache    CacheConfig
	Kafka    KafkaConfig
}

type DatabaseConfig struct {
	Host string
	Port string
	User string
	Pass string
	Name string
}

type CacheConfig struct {
	Size int
}

type KafkaConfig struct {
	Brokers []string
	Topic   string
}

func Load() *Config {
	return &Config{
		Database: DatabaseConfig{
			Host: getEnv("DB_HOST", "localhost"),
			Port: getEnv("DB_PORT", "5432"),
			User: getEnv("DB_USER", "postgres"),
			Pass: getEnv("DB_PASS", "postgres"),
			Name: getEnv("DB_NAME", "orders_db"),
		},
		Cache: CacheConfig{
			Size: getEnvAsInt("CACHE_SIZE", 100),
		},
		Kafka: KafkaConfig{
			Brokers: []string{getEnv("KAFKA_BROKERS", "kafka:9092")},
			Topic:   getEnv("KAFKA_TOPIC", "orders"),
		},
	}
}

func (c *Config) DatabaseURL() string {
	return "postgres://" + c.Database.User + ":" + c.Database.Pass +
		"@" + c.Database.Host + ":" + c.Database.Port +
		"/" + c.Database.Name
}

func getEnv(key, defaultValue string) string {
	if value := os.Getenv(key); value != "" {
		return value
	}
	return defaultValue
}

func getEnvAsInt(key string, defaultValue int) int {
	if value := os.Getenv(key); value != "" {
		if intValue, err := strconv.Atoi(value); err == nil {
			return intValue
		}
	}
	return defaultValue
}
