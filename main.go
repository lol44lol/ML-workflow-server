package main

import (
	"dataset-creator/routes"

	"github.com/gin-gonic/gin"
)

func main() {
	r := gin.Default()

	routes.RegisterRoutes(r)
	err := r.Run(":8080")
	if err != nil {
		return
	}
}
