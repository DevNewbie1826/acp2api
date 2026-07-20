package domain

type (
	RuntimeStatus string
	SessionStatus string
	CommandStatus string
	CommandKind   string
)

const (
	RuntimeStatusStarting   RuntimeStatus = "starting"
	RuntimeStatusReady      RuntimeStatus = "ready"
	RuntimeStatusRunning    RuntimeStatus = "running"
	RuntimeStatusRestarting RuntimeStatus = "restarting"
	RuntimeStatusStopping   RuntimeStatus = "stopping"
	RuntimeStatusStopped    RuntimeStatus = "stopped"
	RuntimeStatusFailed     RuntimeStatus = "failed"
)

const (
	SessionStatusCreating    SessionStatus = "creating"
	SessionStatusActive      SessionStatus = "active"
	SessionStatusIdle        SessionStatus = "idle"
	SessionStatusRecovering  SessionStatus = "recovering"
	SessionStatusUnavailable SessionStatus = "unavailable"
	SessionStatusClosing     SessionStatus = "closing"
	SessionStatusClosed      SessionStatus = "closed"
	SessionStatusDeleting    SessionStatus = "deleting"
	SessionStatusDeleted     SessionStatus = "deleted"
	SessionStatusFailed      SessionStatus = "failed"
)

const (
	CommandStatusQueued           CommandStatus = "queued"
	CommandStatusDispatching      CommandStatus = "dispatching"
	CommandStatusRunning          CommandStatus = "running"
	CommandStatusSucceeded        CommandStatus = "succeeded"
	CommandStatusCancelled        CommandStatus = "cancelled"
	CommandStatusFailed           CommandStatus = "failed"
	CommandStatusUnknown          CommandStatus = "unknown"
	CommandStatusRecoveryRequired CommandStatus = "recovery_required"
)

const (
	CommandKindPrompt CommandKind = "prompt"
	CommandKindCancel CommandKind = "cancel"
	CommandKindClose  CommandKind = "close"
	CommandKindDelete CommandKind = "delete"
)

func ParseRuntimeStatus(raw string) (RuntimeStatus, error) {
	status := RuntimeStatus(raw)
	switch status {
	case RuntimeStatusStarting, RuntimeStatusReady, RuntimeStatusRunning, RuntimeStatusRestarting,
		RuntimeStatusStopping, RuntimeStatusStopped, RuntimeStatusFailed:
		return status, nil
	default:
		return "", invalid("runtime status", raw, "is not recognized", ErrInvalidStatus)
	}
}

func ParseSessionStatus(raw string) (SessionStatus, error) {
	status := SessionStatus(raw)
	switch status {
	case SessionStatusCreating, SessionStatusActive, SessionStatusIdle, SessionStatusRecovering,
		SessionStatusUnavailable, SessionStatusClosing, SessionStatusClosed, SessionStatusDeleting,
		SessionStatusDeleted, SessionStatusFailed:
		return status, nil
	default:
		return "", invalid("session status", raw, "is not recognized", ErrInvalidStatus)
	}
}

func ParseCommandStatus(raw string) (CommandStatus, error) {
	status := CommandStatus(raw)
	switch status {
	case CommandStatusQueued, CommandStatusDispatching, CommandStatusRunning, CommandStatusSucceeded,
		CommandStatusCancelled, CommandStatusFailed, CommandStatusUnknown, CommandStatusRecoveryRequired:
		return status, nil
	default:
		return "", invalid("command status", raw, "is not recognized", ErrInvalidStatus)
	}
}

func ParseCommandKind(raw string) (CommandKind, error) {
	kind := CommandKind(raw)
	switch kind {
	case CommandKindPrompt, CommandKindCancel, CommandKindClose, CommandKindDelete:
		return kind, nil
	default:
		return "", invalid("command kind", raw, "is not recognized", ErrInvalidCommand)
	}
}

func (status RuntimeStatus) String() string { return string(status) }
func (status SessionStatus) String() string { return string(status) }
func (status CommandStatus) String() string { return string(status) }
func (kind CommandKind) String() string     { return string(kind) }
