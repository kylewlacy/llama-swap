package router

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"strconv"
	"strings"

	"github.com/mostlygeek/llama-swap/internal/config"
	"github.com/mostlygeek/llama-swap/internal/router/scheduler"
)

// resizeCommandString chooses the configured command for a capacity change and
// expands ${OLD_CAPACITY} and ${NEW_CAPACITY}.
func resizeCommandString(resize config.ResizeConfig, from, to int64) (string, error) {
	if from == to {
		return "", fmt.Errorf("capacity unchanged (%d)", from)
	}
	command := resize.ResizeCmd
	if command == "" {
		if to > from {
			command = resize.GrowCmd
		} else {
			command = resize.ShrinkCmd
		}
	}
	if strings.TrimSpace(command) == "" {
		direction := "shrink"
		if to > from {
			direction = "grow"
		}
		return "", fmt.Errorf("no %s command configured", direction)
	}
	command = strings.ReplaceAll(command, "${OLD_CAPACITY}", strconv.FormatInt(from, 10))
	command = strings.ReplaceAll(command, "${NEW_CAPACITY}", strconv.FormatInt(to, 10))
	return command, nil
}

// StartResize implements scheduler.Effects for an already-ready target.
func (b *baseRouter) StartResize(plan scheduler.ResizePlan) {
	if plan.Empty() {
		return
	}
	go func() {
		if err := b.runResizeOps(b.shutdownCtx, plan.Before); err != nil {
			b.abortResizeOps(plan.After, err)
			return
		}
		if b.shutdownCtx.Err() != nil {
			b.abortResizeOps(plan.After, b.shutdownCtx.Err())
			return
		}
		b.runResizeOps(b.shutdownCtx, plan.After)
	}()
}

// abortResizeOps releases planner reservations for operations that will not
// run because a prior step or the swap was cancelled.
func (b *baseRouter) abortResizeOps(ops []scheduler.ResizeOp, err error) {
	if len(ops) == 0 {
		return
	}
	if resizer, ok := b.planner.(scheduler.ResizePlanner); ok {
		for _, op := range ops {
			resizer.ResizeDone(op, err)
		}
	}
}

// runResizeOps executes ops in order, stopping at the first failure.
func (b *baseRouter) runResizeOps(ctx context.Context, ops []scheduler.ResizeOp) error {
	for i, op := range ops {
		if err := ctx.Err(); err != nil {
			b.abortResizeOps(ops[i:], err)
			return err
		}
		if err := b.runResize(ctx, op); err != nil {
			b.abortResizeOps(ops[i+1:], err)
			return err
		}
	}
	return nil
}

// runResize executes one resize command and reports its result to the planner.
func (b *baseRouter) runResize(ctx context.Context, op scheduler.ResizeOp) (err error) {
	defer func() {
		if resizer, ok := b.planner.(scheduler.ResizePlanner); ok {
			resizer.ResizeDone(op, err)
		}
	}()
	model, ok := b.config.Models[op.Model]
	if !ok {
		return fmt.Errorf("unknown model %q", op.Model)
	}
	resize, ok := model.Resize[op.Pool]
	if !ok {
		return fmt.Errorf("no resize configuration for pool %q", op.Pool)
	}
	command, err := resizeCommandString(resize, op.From, op.To)
	if err != nil {
		b.logger.Warnf("capacity: resize model=%s pool=%s failed: %v", op.Model, op.Pool, err)
		return err
	}
	args, err := config.SanitizeCommand(command)
	if err != nil {
		b.logger.Warnf("capacity: resize model=%s pool=%s command %q: %v", op.Model, op.Pool, command, err)
		return err
	}
	b.logger.Debugf("capacity: resize model=%s pool=%s %d->%d: %s", op.Model, op.Pool, op.From, op.To, strings.Join(args, " "))
	cmd := exec.CommandContext(ctx, args[0], args[1:]...)
	cmd.Env = append(os.Environ(), model.Env...)
	cmd.Stdout = b.logger
	cmd.Stderr = b.logger
	if err := cmd.Run(); err != nil {
		b.logger.Warnf("capacity: resize model=%s pool=%s %d->%d failed: %v", op.Model, op.Pool, op.From, op.To, err)
		return err
	}
	b.logger.Infof("capacity: resize model=%s pool=%s %d->%d", op.Model, op.Pool, op.From, op.To)
	return nil
}
