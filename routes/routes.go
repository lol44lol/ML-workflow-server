package routes

import (
	"dataset-creator/handlers"
	"dataset-creator/sockets"

	"github.com/gin-gonic/gin"
)

func RegisterRoutes(router *gin.Engine) {

	api := router.Group("/api/v1")

	tabular := api.Group("/tabular")

	{
		tabular.POST("/from-exist-file", handlers.AddExistingDataset)
		tabular.GET("/head", handlers.OpenDatasetHead)
		tabular.GET("/samples", handlers.ReadSamplesFromDataset)
		tabular.POST("/build-pipeline", handlers.BuildPipeLine)
		tabular.POST("/transform-data", handlers.TransformData)
		tabular.POST("/build-model", handlers.BuildModel)
		tabular.GET("/pipeline-state", handlers.GetPipeLineState)
		tabular.GET("/dataset-models", handlers.GetDatasetAllExperiments)
	}

	connections := api.Group("/connections")

	{
		connections.GET("/init-python", sockets.ConnectPythonSocket)
	}
}
