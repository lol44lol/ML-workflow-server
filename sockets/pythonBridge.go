package sockets

import (
	"dataset-creator/types"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"sync"

	"github.com/gin-gonic/gin"
	"github.com/gorilla/websocket"
	"github.com/jinzhu/copier"
)

type SocketProcess struct {
	mu    sync.Mutex
	value int
}

var SOCKET_PROCESS = SocketProcess{
	value: 0,
}

const PYTHON_SOCKET_NAME = "python-socket-bridge"

// EVENTS
const EVENT_DATASET_LOAD = "DATASET_LOAD"
const EVENT_DATASET_HEAD = "DATASET_HEAD"
const EVENT_DATASET_READ_SAMPLES = "DATASET_READ_SAMPLE"
const EVENT_DATASET_BUILD_PIPELINE = "DATASET_BUILD_PIPELINE"
const EVENT_DATASET_TRANSFORM_DATA = "DATASET_TRANSFORM_DATA"
const EVENT_MODEL_BUILD_NEW_MODEL = "MODEL_BUILD_NEW_MODEL"

const EVENT_PIPELINE_ONE_HOT_ENCODER_INITIALIZING = "pipeline_one_hot_encoder:initializing"
const EVENT_PIPELINE_ONE_HOT_ENCODER_FITTED = "pipeline_one_hot_encoder:fitted"
const EVENT_PIPELINE_ONE_HOT_ENCODER_SAVED = "pipeline_one_hot_encoder:saved"

const EVENT_MODEL_BUILT_FINISHED = "model_building:finished"

var upgrader = websocket.Upgrader{
	ReadBufferSize:  1024,
	WriteBufferSize: 1024,
	CheckOrigin:     func(r *http.Request) bool { return true },
}

type BUILT_MODEL_HUB struct {
	MUX            sync.Mutex
	DATASET_MODELS map[string]types.DatasetModels
}

var BuildModelHub = BUILT_MODEL_HUB{
	DATASET_MODELS: map[string]types.DatasetModels{},
}

var SOCKETS = map[string]*websocket.Conn{}

var HANDLERS = map[string]func(output types.PythonBridgeMessengerOutput){
	"DATASET_TRANSFORMED_DATA":                  OnPipelineTransformData,
	EVENT_PIPELINE_ONE_HOT_ENCODER_INITIALIZING: OnPipelineCurrentStateUpdate,
	EVENT_PIPELINE_ONE_HOT_ENCODER_FITTED:       OnPipelineCurrentStateUpdate,
	EVENT_PIPELINE_ONE_HOT_ENCODER_SAVED:        OnPipelineCurrentStateUpdate,

	EVENT_MODEL_BUILT_FINISHED: OnModelGetBuilt,
}

var LISTENERS = map[int]func(output types.PythonBridgeMessengerOutput){}

func ConnectPythonSocket(c *gin.Context) {
	conn, err := upgrader.Upgrade(c.Writer, c.Request, nil)
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}

	SOCKETS[PYTHON_SOCKET_NAME] = conn

	for {
		var message types.PythonBridgeMessengerOutput
		err := conn.ReadJSON(&message)
		if err != nil {
			fmt.Println("Error reading from websocket ", err.Error())
			continue
		}
		fmt.Println("Reading the message : ", message.Event)
		handler, exist := HANDLERS[message.Event]
		listener, listenerExists := LISTENERS[message.ProcessID]
		if exist {
			handler(message)
		}

		if listenerExists {
			listener(message)
		}
	}

}

func SendSocketMessage(message types.PythonBridgeMessenger, listener func(output types.PythonBridgeMessengerOutput)) {
	SOCKET_PROCESS.mu.Lock()
	defer SOCKET_PROCESS.mu.Unlock()

	processID := SOCKET_PROCESS.value
	LISTENERS[processID] = listener
	SOCKET_PROCESS.value++
	message.ProcessID = processID
	err := SOCKETS[PYTHON_SOCKET_NAME].WriteJSON(message)
	if err != nil {
		fmt.Println("Couldn't send message to Python")
	}
}

type OnPipelineTransformDataInput struct {
	Transformed  bool   `json:"transformed"`
	PipeLineName string `json:"pipeline_name"`
	FileName     string `json:"file_name"`
}

type PipelineCurrentStateInput struct {
	PipeLineName string `json:"pipeline_name"`
	FileName     string `json:"file_name"`
}

func OnPipelineTransformData(message types.PythonBridgeMessengerOutput) {
	if message.HasError {
		return
	}

	var data OnPipelineTransformDataInput
	err := json.Unmarshal(message.Data, &data)
	if err != nil {
		//	TODO SEND SOMETHING BACK TO THE PYTHON SERVER
		return
	}

	var state types.TabularDatasetPipelineSate
	path := "assets/pipelines/" + data.FileName + "/" + data.PipeLineName + ".json"
	fileContent, err := os.ReadFile(path)
	if err != nil {
		// TODO - ASK the python server to retrieve the file
	}

	err = json.Unmarshal(fileContent, &state)
	if err != nil {
		// TODO = ASK Python server to retrive the file back
		return
	}

	state.CurrentState = "PIPELINE_COMPLETED"

	stringifiedState, err := json.Marshal(state)
	os.WriteFile(path, stringifiedState, 0644)
}

func OnPipelineCurrentStateUpdate(message types.PythonBridgeMessengerOutput) {
	fmt.Println("okay saving the event ", message.Event)
	if message.HasError {
		return
	}

	var data PipelineCurrentStateInput
	err := json.Unmarshal(message.Data, &data)
	if err != nil {
		//	TODO SEND SOMETHING BACK TO THE PYTHON SERVER
		fmt.Println("error : ", err.Error())
		return
	}

	var state types.TabularDatasetPipelineSate
	path := "assets/pipelines/" + data.FileName + "/" + data.PipeLineName + ".json"
	fileContent, err := os.ReadFile(path)
	if err != nil {
		fmt.Println("error: ", err.Error())
		// TODO - ASK the python server to retrieve the file
	}

	err = json.Unmarshal(fileContent, &state)
	if err != nil {
		// TODO = ASK Python server to retrive the file back

		fmt.Println("error : ", err.Error())

		return
	}

	state.CurrentState = message.Event

	stringifiedState, err := json.Marshal(state)
	os.WriteFile(path, stringifiedState, 0644)
}

type ModelBuiltOutput struct {
	ExperimentName string          `json:"experiment_name"`
	FileName       string          `json:"file_name"`
	Metrics        json.RawMessage `json:"metrics"`
	ModelName      string          `json:"model_name"`
	PipelineName   string          `json:"pipeline_name"`
	Arguments      json.RawMessage `json:"arguments"`
}

func OnModelGetBuilt(message types.PythonBridgeMessengerOutput) {
	if message.HasError {
		return
	}

	var modelBuildOutput ModelBuiltOutput
	err := json.Unmarshal(message.Data, &modelBuildOutput)
	if err != nil {
		// todo - return to the websocket to remove them
		fmt.Println("error : ", err.Error())
		return
	}

	model := types.Model{
		ExperimentName: modelBuildOutput.ExperimentName,
		ModelName:      modelBuildOutput.ModelName,
		PipelineName:   modelBuildOutput.PipelineName,
		Metrics:        string(modelBuildOutput.Metrics),
		Arguments:      string(modelBuildOutput.Arguments),
	}

	BuildModelHub.MUX.Lock()
	defer BuildModelHub.MUX.Unlock()
	dataset, exist := BuildModelHub.DATASET_MODELS[modelBuildOutput.FileName]
	basePath := "assets/outputs"
	if !exist {
		data, err := os.ReadFile(basePath + "/" + modelBuildOutput.FileName + ".json")
		if err != nil && !errors.Is(err, os.ErrNotExist) {
			fmt.Println("error : ", err.Error())
			return
		} else if err != nil && errors.Is(err, os.ErrNotExist) {

		} else {
			var datasetModels types.DatasetModels
			err = json.Unmarshal(data, &datasetModels)
			if err != nil {
				fmt.Println("error : ", err.Error())
			} else {
				dataset = datasetModels
			}
		}

	}
	if !exist {
		BuildModelHub.DATASET_MODELS[modelBuildOutput.FileName] = types.DatasetModels{
			FileName: modelBuildOutput.FileName,
			Models:   []types.Model{model},
		}

		dataset = BuildModelHub.DATASET_MODELS[modelBuildOutput.FileName]
	} else {
		models := dataset.Models
		foundModel := false
		for index, searchingModel := range models {

			if searchingModel.ModelName == modelBuildOutput.ModelName && searchingModel.PipelineName == modelBuildOutput.PipelineName && searchingModel.Arguments == model.Arguments {
				err = copier.Copy(&searchingModel, &model)
				foundModel = true
				models[index] = searchingModel
				if err != nil {
					//todo - do something
					fmt.Println("error : ", err.Error())
				}
			}

		}

		if !foundModel {
			models = append(models, model)
			dataset.Models = models
			BuildModelHub.DATASET_MODELS[modelBuildOutput.FileName] = dataset
		}
	}

	marshled_dataset, err := json.Marshal(dataset)
	if err != nil {
		fmt.Println("error : ", err.Error())
		return
	}

	os.MkdirAll(basePath, os.ModePerm)

	os.WriteFile(basePath+"/"+dataset.FileName+".json", marshled_dataset, 0644)

}
