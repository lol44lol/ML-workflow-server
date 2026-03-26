package types

type PythonTabularDatasetPipeline struct {
	RemoveFields        []string `json:"remove_fields"`
	NoneNullValueAction string   `json:"none_null_value_action"`
	Model               string   `json:"model"`
	PredictLabel        string   `json:"predict_label"`
	FileName            string   `json:"file_name"`
	PipeLineName        string   `json:"pipeline_name"`
	CategoricalFields   []string `json:"categorical_fields"`
	NumericalFields     []string `json:"numerical_fields"`
	Scaler              string   `json:"scaler"`
}

type TabularDatasetPipelineSate struct {
	RemoveFields        []string `json:"remove_fields"`
	NoneNullValueAction string   `json:"none_null_value_action"`
	Model               string   `json:"model"`
	PredictLabel        string   `json:"predict_label"`
	FileName            string   `json:"file_name"`
	PipeLineName        string   `json:"pipeline_name"`
	CategoricalFields   []string `json:"categorical_fields"`
	NumericalFields     []string `json:"numerical_fields"`
	Scaler              string   `json:"scaler"`
	CurrentState        string   `json:"current_state"`
}
