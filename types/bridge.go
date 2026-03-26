package types

import "encoding/json"

type PythonBridgeMessenger struct {
	Event     string          `json:"event"`
	Data      json.RawMessage `json:"data"`
	ProcessID int             `json:"process_id"`
}

type PythonBridgeMessengerOutput struct {
	Event     string          `json:"event"`
	Data      json.RawMessage `json:"data"`
	ProcessID int             `json:"process_id"`
	Error     string          `json:"error"`
	HasError  bool            `json:"has_error"`
}
