package fileHandlers

import (
	"errors"
	"os"
)

func CheckExistingFiles(path string) (bool, bool) {
	_, err := os.Stat(path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return false, false
		}
		return false, true

	}
	return true, false
}
