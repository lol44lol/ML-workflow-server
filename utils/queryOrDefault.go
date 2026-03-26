package utils

import "strconv"

func ParsedOrDefaultInt(stringed string, defaultValue int) int {
	value, err := strconv.Atoi(stringed)
	if err != nil {
		return defaultValue
	}
	return value
}
