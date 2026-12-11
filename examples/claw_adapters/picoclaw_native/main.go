// Package main hosts one request-owned PicoClaw direct session.
package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"os"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/rs/zerolog"
	"github.com/sipeed/picoclaw/pkg/agent"
	"github.com/sipeed/picoclaw/pkg/bus"
	"github.com/sipeed/picoclaw/pkg/config"
	"github.com/sipeed/picoclaw/pkg/providers"
	"github.com/sipeed/picoclaw/pkg/session"
)

const (
	format         = "picoclaw-0.3.1-snapshot-v1"
	sessionKey     = "agent:main:direct:demo"
	maxPacketBytes = 256 * 1024
	maxStateBytes  = 128 * 1024
	turnTimeout    = 15 * time.Second
)

type snapshot struct {
	Format   string              `json:"format"`
	Messages []providers.Message `json:"messages"`
	Summary  string              `json:"summary"`
}

type request struct {
	Message string    `json:"message"`
	Prior   *snapshot `json:"prior"`
}

type result struct {
	Reply string   `json:"reply"`
	State snapshot `json:"state"`
}

func checkSnapshot(state *snapshot) error {
	if state.Format != format || state.Messages == nil {
		return errors.New("invalid session snapshot")
	}
	for _, message := range state.Messages {
		switch message.Role {
		case "user", "assistant", "tool":
		default:
			return errors.New("unsupported session message role")
		}
		if len(message.Media) != 0 || len(message.Attachments) != 0 {
			return errors.New("session media is unsupported")
		}
	}
	data, err := json.Marshal(state)
	if err != nil || len(data) > maxStateBytes {
		return errors.New("session snapshot exceeds its size limit")
	}
	return nil
}

func readRequest(input io.Reader) (request, error) {
	var req request
	data, err := io.ReadAll(io.LimitReader(input, maxPacketBytes+1))
	if err != nil || len(data) > maxPacketBytes || !utf8.Valid(data) {
		return req, errors.New("invalid request packet")
	}
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.DisallowUnknownFields()
	if decoder.Decode(&req) != nil || decoder.Decode(new(any)) != io.EOF ||
		strings.TrimSpace(req.Message) == "" {
		return req, errors.New("invalid request packet")
	}
	if req.Prior != nil {
		return req, checkSnapshot(req.Prior)
	}
	return req, nil
}

func execute(req request) ([]byte, error) {
	path := os.Getenv(config.EnvConfig)
	if path == "" {
		return nil, errors.New("PICOCLAW_CONFIG is required")
	}
	cfg, err := config.LoadConfig(path)
	if err != nil {
		return nil, errors.New("unable to load PicoClaw config")
	}
	manager := cfg.Agents.Defaults.ContextManager
	if len(cfg.Agents.List) != 0 || (manager != "" && manager != "legacy") {
		return nil, errors.New("a single default agent with legacy context is required")
	}

	provider, model, err := providers.CreateProvider(cfg)
	if err != nil {
		return nil, errors.New("unable to configure PicoClaw model")
	}
	if model != "" {
		cfg.Agents.Defaults.ModelName = model
	}
	store := session.NewSessionManager("")
	store.GetOrCreate(sessionKey)
	if req.Prior != nil {
		store.SetHistory(sessionKey, req.Prior.Messages)
		store.SetSummary(sessionKey, req.Prior.Summary)
		if len(store.GetHistory(sessionKey)) != len(req.Prior.Messages) {
			return nil, errors.New("PicoClaw rejected its session history")
		}
	}

	msgBus := bus.NewMessageBus()
	defer msgBus.Close()
	loop := agent.NewDirectSessionLoop(cfg, msgBus, provider, func() session.SessionStore { return store })
	defer loop.Close()

	ctx, cancel := context.WithTimeout(context.Background(), turnTimeout)
	defer cancel()
	reply, err := loop.ProcessDirect(ctx, req.Message, sessionKey)
	if err != nil || strings.TrimSpace(reply) == "" {
		return nil, errors.New("PicoClaw did not complete the turn")
	}
	state := snapshot{Format: format, Messages: store.GetHistory(sessionKey), Summary: store.GetSummary(sessionKey)}
	if err := checkSnapshot(&state); err != nil {
		return nil, err
	}
	packet, err := json.Marshal(result{Reply: reply, State: state})
	if err != nil || len(packet)+1 > maxPacketBytes {
		return nil, errors.New("PicoClaw reply exceeds its size limit")
	}
	return append(packet, '\n'), nil
}

func run(stdout, stderr *os.File) (code int) {
	defer func() {
		if recover() != nil {
			fmt.Fprintln(stderr, "PicoClaw runner failed.")
			code = 1
		}
	}()
	if len(os.Args) != 1 {
		fmt.Fprintln(stderr, "PicoClaw runner reads the request from stdin.")
		return 1
	}
	quiet, err := os.OpenFile(os.DevNull, os.O_WRONLY, 0)
	if err != nil {
		fmt.Fprintln(stderr, "PicoClaw runner could not isolate its logs.")
		return 1
	}
	defer quiet.Close()
	os.Stdout, os.Stderr = quiet, quiet
	log.SetOutput(io.Discard)
	zerolog.SetGlobalLevel(zerolog.Disabled)

	req, err := readRequest(os.Stdin)
	if err == nil {
		var packet []byte
		packet, err = execute(req)
		if err == nil {
			if _, err := stdout.Write(packet); err == nil {
				return 0
			}
			err = errors.New("unable to write PicoClaw result")
		}
	}
	fmt.Fprintln(stderr, err)
	return 1
}

func main() {
	os.Exit(run(os.Stdout, os.Stderr))
}
