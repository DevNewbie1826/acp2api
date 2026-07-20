//go:build windows

package bridge

import "os/exec"

func configureProcessGroup(_ *exec.Cmd) {}

func terminateProcessGroup(command *exec.Cmd) {
	_ = command.Process.Kill()
}
