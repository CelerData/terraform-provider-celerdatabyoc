package cluster

import (
	"fmt"
	"strings"
)

// wrapUnsupported turns the plain "Not Found" an older backend answers for an
// endpoint it does not have into an error that says what to do about it.
func wrapUnsupported(err error, op string) error {
	if err == nil {
		return nil
	}
	msg := strings.TrimSpace(err.Error())
	if msg == "Not Found" || strings.Contains(msg, "404 page not found") || strings.Contains(msg, "404 Not Found") {
		return fmt.Errorf("%s is not supported by this CelerData backend yet; the backend needs to be upgraded", op)
	}
	return err
}
