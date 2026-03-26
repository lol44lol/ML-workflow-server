package types

type DatasetModels struct {
	FileName string  `json:"file_name"`
	Models   []Model `json:"models"`
}

type Model struct {
	ExperimentName string `json:"experiment_name"`
	PipelineName   string `json:"pipeline_name"`
	ModelName      string `json:"model_name"`
	Metrics        string `json:"metrics"`
	Arguments      string `json:"arguments"`
}
