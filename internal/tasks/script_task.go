package tasks

import (
	"bytes"
	"context"
	"fmt"
	"os/exec"
	"strings"

	"github.com/rsmart-06/taskforge/internal/model"
)

type ScriptTask struct{}

func NewScriptTask() *ScriptTask { return &ScriptTask{} }

func (s *ScriptTask) Type() string { return "script" }

func (s *ScriptTask) Validate(config map[string]any) []model.ValidationError {
	if _, ok := config["command"]; !ok {
		return []model.ValidationError{{Field: "command", Message: "command is required"}}
	}
	return nil
}

func (s *ScriptTask) Execute(ctx context.Context, input Input) (Output, error) {
	command, _ := input.Config["command"].(string)
	if command == "" {
		return Output{}, fmt.Errorf("command is required")
	}

	shell := "sh"
	flag := "-c"
	if sh, ok := input.Config["shell"].(string); ok && sh != "" {
		shell = sh
	}

	cmd := exec.CommandContext(ctx, shell, flag, command)
	if wd, ok := input.Config["workingDir"].(string); ok && wd != "" {
		cmd.Dir = wd
	}
	if env, ok := input.Config["env"].(map[string]any); ok {
		for k, v := range env {
			cmd.Env = append(cmd.Env, fmt.Sprintf("%s=%s", k, fmt.Sprint(v)))
		}
	}

	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr

	err := cmd.Run()
	exitCode := 0
	if err != nil {
		if ctx.Err() != nil {
			return Output{}, fmt.Errorf("script killed: %w", ctx.Err())
		}
		if exitErr, ok := err.(*exec.ExitError); ok {
			exitCode = exitErr.ExitCode()
		} else {
			return Output{}, Retryable(err)
		}
	}

	failOnStderr := false
	if v, ok := input.Config["failOnStderr"].(bool); ok {
		failOnStderr = v
	}
	expectExit := 0
	if v, ok := input.Config["expectExitCode"].(float64); ok {
		expectExit = int(v)
	}

	result := map[string]any{
		"stdout":   strings.TrimSpace(stdout.String()),
		"stderr":   strings.TrimSpace(stderr.String()),
		"exitCode": exitCode,
	}

	if failOnStderr && stderr.Len() > 0 && exitCode == 0 {
		return Output{Data: result}, fmt.Errorf("script wrote to stderr")
	}
	if exitCode != expectExit {
		return Output{Data: result}, fmt.Errorf("exit code %d, expected %d", exitCode, expectExit)
	}

	return Output{Data: result}, nil
}

var _ Handler = (*ScriptTask)(nil)
