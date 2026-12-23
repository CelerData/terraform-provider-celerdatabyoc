package cluster

import (
	"fmt"
	"strings"
)

// wrapUnsupported explains the 404 an older backend returns for a missing endpoint.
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
