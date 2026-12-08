package health

import (
	"fmt"
	"net/http"
)

func netJoin(port int) string { return fmt.Sprintf(":%d", port) }

var _ = http.StatusOK
