package bridge

import (
	"context"
	"time"
)

const acpActionTimeout = 10 * time.Second

func acpActionContext(parent context.Context) (context.Context, context.CancelFunc) {
	return context.WithTimeout(parent, acpActionTimeout)
}
