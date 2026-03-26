package handlers

import (
	"dataset-creator/fileHandlers"
	"dataset-creator/sockets"
	"dataset-creator/types"
	"dataset-creator/utils"
	"encoding/csv"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"path/filepath"

	"github.com/gin-gonic/gin"
	"github.com/jinzhu/copier"
)

type TabularDatasetInput struct {
	ProjectName string `json:"projectName"`
	ProjectInfo string `json:"projectInfo"`
}

type DatasetOpenInput struct {
	Filename string `json:"file_name"`
	FilePath string `json:"file_path"`
}

type DatasetHeadReadInput struct {
	Filename string `json:"file_name"`
}

type DatasetNSamplesReadInput struct {
	Filename string `json:"file_name"`
	Rows     int    `json:"rows"`
}

func createSendData(c *gin.Context, done chan bool) func(message types.PythonBridgeMessengerOutput) {
	listener := func(message types.PythonBridgeMessengerOutput) {
		c.JSON(http.StatusOK, message)
		done <- true
	}

	return listener
}

func nothing(message types.PythonBridgeMessengerOutput) {

}

func addNewDataset(r *gin.Context) {
	var tabularDatasetInput TabularDatasetInput
	err := r.ShouldBindJSON(&tabularDatasetInput)
	if err != nil {
		r.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}

	filePath := "tabular /" + tabularDatasetInput.ProjectName
	fileHandlers.CheckExistingFiles(filePath)
}

func AddExistingDataset(c *gin.Context) {
	file, err := c.FormFile("file")
	if err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}

	if file == nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "file cannot be null"})
		return
	}

	filePath := "tabular/" + file.Filename
	exist, fileError := fileHandlers.CheckExistingFiles(filePath)

	if fileError {
		c.JSON(http.StatusInternalServerError, gin.H{"error": "file already exists"})
		return
	}

	if exist {
		c.JSON(http.StatusBadRequest, gin.H{"error": "file already exists"})
		return
	}

	err = c.SaveUploadedFile(file, filePath)
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}
	c.JSON(http.StatusOK, gin.H{"saved": true})
}

func DatasetHead(c *gin.Context) {
	fileName := c.Query("fileName")
	rows := utils.ParsedOrDefaultInt(c.Query("rows"), 10)
	if fileName == "" {
		c.JSON(http.StatusBadRequest, gin.H{"error": "fileName cannot be empty"})
		return
	}
	filePath := "tabular/" + fileName
	file, err := os.Open(filePath)

	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": "could not open the file"})
		return
	}
	defer file.Close()

	reader := csv.NewReader(file)
	csvHead := [][]string{}
	for i := 0; i < rows+1; i++ {
		data, err := reader.Read()
		if err != nil {
			continue
		}
		csvHead = append(csvHead, data)
	}

	c.JSON(http.StatusOK, gin.H{"header": csvHead})
}

func OpenDatasetHead(c *gin.Context) {
	fileName := c.Query("fileName")
	if fileName == "" {
		c.JSON(http.StatusBadRequest, gin.H{"error": "fileName cannot be empty"})
		return
	}

	tempFilePath := "tabular/" + fileName
	_, err := os.Open(tempFilePath)
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}

	absolutePath, _ := filepath.Abs(tempFilePath)
	rawInputObject, err := json.Marshal(DatasetOpenInput{Filename: fileName, FilePath: absolutePath})

	var message = types.PythonBridgeMessenger{
		Event:     sockets.EVENT_DATASET_LOAD,
		ProcessID: 0,
		Data:      rawInputObject,
	}

	rawHeadObject, err := json.Marshal(DatasetHeadReadInput{Filename: fileName})
	var readHead = types.PythonBridgeMessenger{
		Event:     sockets.EVENT_DATASET_HEAD,
		ProcessID: 0,
		Data:      rawHeadObject,
	}

	done := make(chan bool)

	sockets.SendSocketMessage(message, nothing)
	sockets.SendSocketMessage(readHead, createSendData(c, done))

	canExist := <-done
	fmt.Println(canExist)
}

func ReadSamplesFromDataset(c *gin.Context) {
	fileName := c.Query("fileName")
	rows := utils.ParsedOrDefaultInt(c.Query("rows"), 10)
	if fileName == "" {
		c.JSON(http.StatusBadRequest, gin.H{"error": "fileName cannot be empty"})
		return
	}

	var data = DatasetNSamplesReadInput{
		Rows:     rows,
		Filename: fileName,
	}

	rawData, err := json.Marshal(data)
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}

	var message = types.PythonBridgeMessenger{
		Event:     sockets.EVENT_DATASET_READ_SAMPLES,
		ProcessID: 0,
		Data:      rawData,
	}

	done := make(chan bool)
	sockets.SendSocketMessage(message, createSendData(c, done))
	result := <-done
	if result {

	}

}

const PIPELINE_STATE_INITIALIZED = "initialized"

func BuildPipeLine(c *gin.Context) {
	var pipeline types.PythonTabularDatasetPipeline
	err := c.BindJSON(&pipeline)
	if err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}

	rawPipeLine, err := json.Marshal(&pipeline)

	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}

	var message = types.PythonBridgeMessenger{
		Data:      rawPipeLine,
		ProcessID: 0,
		Event:     sockets.EVENT_DATASET_BUILD_PIPELINE,
	}

	done := make(chan bool)

	var pipelineState types.TabularDatasetPipelineSate

	err = copier.Copy(&pipelineState, &pipeline)
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}

	saveAndSendInfo := func(message types.PythonBridgeMessengerOutput) {

		pipelineState.CurrentState = PIPELINE_STATE_INITIALIZED
		basePath := "assets/pipelines/" + pipeline.FileName
		fmt.Println("Making the directories")
		os.MkdirAll(basePath, os.ModePerm)
		filePath := basePath + "/" + pipeline.PipeLineName + ".json"

		pipelineStringified, err := json.MarshalIndent(pipelineState, "", " ")
		if err != nil {
			c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
			done <- true
		}

		fmt.Println("Writing the pipeline to the file")
		err = os.WriteFile(filePath, pipelineStringified, 0644)
		if err != nil {

			//SEND to reverse the pipeline since go can't handle it
			//sockets.SendSocketMessage()
			c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})

			done <- true
			return
		}
		c.JSON(http.StatusOK, message)
		done <- true
	}

	sockets.SendSocketMessage(message, saveAndSendInfo)
	result := <-done

	if result {

	}

	fmt.Println("Okay returning")
}

func GetPipeLineState(c *gin.Context) {
	fileName := c.Query("file_name")
	pipelineName := c.Query("pipeline_name")

	if fileName == "" || pipelineName == "" {
		c.JSON(http.StatusBadRequest, gin.H{"error": "fileName or pipelineName cannot be empty"})
		return
	}

	path := "assets/pipelines/" + fileName + "/" + pipelineName + ".json"
	file, err := os.ReadFile(path)

	if err != nil && errors.Is(err, os.ErrNotExist) {
		c.JSON(http.StatusOK, gin.H{"error": "file does not exist"})
		return
	} else if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}
	var state types.TabularDatasetPipelineSate
	err = json.Unmarshal(file, &state)
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}

	c.JSON(http.StatusOK, state)
}

type TransformDataInput struct {
	FileName     string `json:"file_name"`
	PipeLineName string `json:"pipeline_name"`
}

func TransformData(c *gin.Context) {
	var transformInput TransformDataInput
	err := c.BindJSON(&transformInput)
	if err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}

	rawTransformInput, err := json.Marshal(transformInput)
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}

	var message = types.PythonBridgeMessenger{
		Data:  rawTransformInput,
		Event: sockets.EVENT_DATASET_TRANSFORM_DATA,
	}

	done := make(chan bool)
	sockets.SendSocketMessage(message, createSendData(c, done))
	result := <-done
	if result {

	}
}

type BuildModelInput struct {
	Model          string          `json:"model_name"`
	ExperimentName string          `json:"experiment_name"`
	FileName       string          `json:"file_name"`
	PipelineName   string          `json:"pipeline_name"`
	Arguments      json.RawMessage `json:"arguments"`
	Metrics        json.RawMessage `json:"metrics"`
}

func BuildModel(c *gin.Context) {
	var buildModelInput BuildModelInput
	err := c.BindJSON(&buildModelInput)
	if err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}

	rawBuildModelInput, err := json.Marshal(buildModelInput)
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}

	var message = types.PythonBridgeMessenger{
		Data:  rawBuildModelInput,
		Event: sockets.EVENT_MODEL_BUILD_NEW_MODEL,
	}

	done := make(chan bool)
	sockets.SendSocketMessage(message, createSendData(c, done))
	result := <-done
	if result {

	}
}

func GetDatasetAllExperiments(c *gin.Context) {
	fileName := c.Query("file_name")
	c.File("assets/outputs/" + fileName + ".json")
	return
}
