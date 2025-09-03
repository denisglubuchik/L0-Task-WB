package main

import (
	"log"
	"orders-service/internal/app"
)

func main() {
	a, err := app.NewApp()
	if err != nil {
		log.Fatalf("Failed to init app: %v", err)
	}
	a.Run()
}
