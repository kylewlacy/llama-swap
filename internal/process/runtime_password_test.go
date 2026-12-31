package process

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"regexp"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/mostlygeek/llama-swap/internal/config"
	"github.com/mostlygeek/llama-swap/internal/logmon"
)

func TestProcessCommand_GeneratePassword(t *testing.T) {
	pattern := regexp.MustCompile(`^[A-Za-z0-9]{32}$`)
	seen := make(map[string]struct{})
	for i := 0; i < 32; i++ {
		password, err := generatePassword()
		if err != nil {
			t.Fatalf("generatePassword: %v", err)
		}
		if !pattern.MatchString(password) {
			t.Fatalf("password %q does not match %s", password, pattern)
		}
		if _, duplicate := seen[password]; duplicate {
			t.Fatalf("generatePassword returned duplicate %q", password)
		}
		seen[password] = struct{}{}
	}
}

func TestProcessCommand_RuntimeModelConfig(t *testing.T) {
	original := config.ModelConfig{
		Cmd:              "server --api-key ${PASSWORD} --api-key-file ${PASSWORD_FILE}",
		CmdStop:          "kill ${PID} ${PASSWORD} ${PASSWORD_FILE}",
		Env:              []string{"LLAMA_API_KEY=${PASSWORD}", "KEY_FILE=${PASSWORD_FILE}", "PLAIN=1"},
		Proxy:            "http://localhost:8080/${PASSWORD}",
		CheckEndpoint:    "/health/${PASSWORD_FILE}",
		UpstreamPassword: "${PASSWORD}",
	}
	values := config.RuntimeMacroValues{Password: "abc123", PasswordFile: "/tmp/key"}

	resolved := runtimeModelConfig(original, values)

	if resolved.Cmd != "server --api-key abc123 --api-key-file /tmp/key" {
		t.Errorf("Cmd = %q", resolved.Cmd)
	}
	if resolved.CmdStop != "kill ${PID} abc123 /tmp/key" {
		t.Errorf("CmdStop = %q", resolved.CmdStop)
	}
	if strings.Join(resolved.Env, ",") != "LLAMA_API_KEY=abc123,KEY_FILE=/tmp/key,PLAIN=1" {
		t.Errorf("Env = %v", resolved.Env)
	}
	if resolved.Proxy != "http://localhost:8080/abc123" {
		t.Errorf("Proxy = %q", resolved.Proxy)
	}
	if resolved.CheckEndpoint != "/health//tmp/key" {
		t.Errorf("CheckEndpoint = %q", resolved.CheckEndpoint)
	}
	if resolved.UpstreamPassword != "abc123" {
		t.Errorf("UpstreamPassword = %q", resolved.UpstreamPassword)
	}
	if !strings.Contains(original.Cmd, "${PASSWORD}") || !strings.Contains(original.Env[0], "${PASSWORD}") {
		t.Errorf("runtimeModelConfig mutated the stored config: %+v", original)
	}
}

func TestProcessCommand_UsesPasswordFile(t *testing.T) {
	tests := []struct {
		name string
		cfg  config.ModelConfig
		want bool
	}{
		{"not used", config.ModelConfig{Cmd: "server --api-key ${PASSWORD}"}, false},
		{"cmd", config.ModelConfig{Cmd: "server --api-key-file ${PASSWORD_FILE}"}, true},
		{"cmdStop", config.ModelConfig{Cmd: "server", CmdStop: "rm ${PASSWORD_FILE}"}, true},
		{"env", config.ModelConfig{Cmd: "server", Env: []string{"KEY_FILE=${PASSWORD_FILE}"}}, true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := usesPasswordFile(tt.cfg); got != tt.want {
				t.Errorf("usesPasswordFile() = %v, want %v", got, tt.want)
			}
		})
	}
}

func TestProcessCommand_WritePasswordFile(t *testing.T) {
	path, err := writePasswordFile("abc123")
	if err != nil {
		t.Fatalf("writePasswordFile: %v", err)
	}
	t.Cleanup(func() { _ = os.Remove(path) })

	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("reading password file: %v", err)
	}
	if got := strings.TrimSpace(string(data)); got != "abc123" {
		t.Errorf("password file = %q, want %q", got, "abc123")
	}
	if runtime.GOOS != "windows" {
		info, err := os.Stat(path)
		if err != nil {
			t.Fatalf("stat password file: %v", err)
		}
		if perm := info.Mode().Perm(); perm&0o077 != 0 {
			t.Errorf("password file mode = %o, want no group/other access", perm)
		}
	}
}

func TestProcessCommand_ApplyUpstreamAuth(t *testing.T) {
	tests := []struct {
		name          string
		disable       bool
		password      string
		wantAuth      string
		wantAPIKey    string
		wantClientKey bool
	}{
		{
			name:          "passthrough keeps client credentials",
			wantAuth:      "Bearer client-key",
			wantAPIKey:    "client-key",
			wantClientKey: true,
		},
		{
			name:       "disable passthrough strips client credentials",
			disable:    true,
			wantAuth:   "",
			wantAPIKey: "",
		},
		{
			name:       "upstream password replaces client credentials",
			password:   "server-pass",
			wantAuth:   "Bearer server-pass",
			wantAPIKey: "server-pass",
		},
		{
			name:       "upstream password replaces even with passthrough enabled",
			disable:    true,
			password:   "server-pass",
			wantAuth:   "Bearer server-pass",
			wantAPIKey: "server-pass",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			header := http.Header{}
			header.Set("Authorization", "Bearer client-key")
			header.Set("X-Api-Key", "client-key")
			header.Set("X-Other", "keep")

			applyUpstreamAuth(header, tt.disable, tt.password)

			if got := header.Get("Authorization"); got != tt.wantAuth {
				t.Errorf("Authorization = %q, want %q", got, tt.wantAuth)
			}
			if got := header.Get("X-Api-Key"); got != tt.wantAPIKey {
				t.Errorf("X-Api-Key = %q, want %q", got, tt.wantAPIKey)
			}
			if got := header.Get("X-Other"); got != "keep" {
				t.Errorf("X-Other = %q, want keep", got)
			}
			if tt.wantClientKey && header.Get("Authorization") != "Bearer client-key" {
				t.Error("client credential was not passed through")
			}
		})
	}
}

func TestProcessCommand_RuntimePassword(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("test launcher uses a POSIX shell script")
	}

	dir := t.TempDir()
	capturePassword := filepath.Join(dir, "password")
	capturePath := filepath.Join(dir, "file_path")
	captureCopy := filepath.Join(dir, "file_copy")
	captureEnv := filepath.Join(dir, "env_password")
	script := filepath.Join(dir, "launch.sh")
	scriptBody := `#!/bin/sh
printf '%s' "$1" > "$CAPTURE_PASSWORD"
printf '%s' "$2" > "$CAPTURE_PATH"
cp "$2" "$CAPTURE_COPY"
printf '%s' "$LLAMA_API_KEY" > "$CAPTURE_ENV"
exec sleep 30
`
	if err := os.WriteFile(script, []byte(scriptBody), 0o755); err != nil {
		t.Fatalf("writing launcher: %v", err)
	}

	var mu sync.Mutex
	var bearer, apiKey string
	validPassword := regexp.MustCompile(`^[A-Za-z0-9]{32}$`)
	mock := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		auth := r.Header.Get("Authorization")
		key := r.Header.Get("X-Api-Key")
		token := strings.TrimPrefix(auth, "Bearer ")
		if !strings.HasPrefix(auth, "Bearer ") || !validPassword.MatchString(token) || key != token {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		mu.Lock()
		bearer = auth
		apiKey = key
		mu.Unlock()
		if r.URL.Path == "/v1/models" {
			w.Header().Set("Content-Type", "application/json")
			_, _ = io.WriteString(w, `{"data":[]}`)
			return
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer mock.Close()

	logger := logmon.NewWriter(io.Discard)
	p, err := New(context.Background(), t.Name(), config.ModelConfig{
		Cmd:                fmt.Sprintf("%s ${PASSWORD} ${PASSWORD_FILE}", script),
		Proxy:              mock.URL,
		CheckEndpoint:      "/health",
		HealthCheckTimeout: 10,
		UpstreamPassword:   "${PASSWORD}",
		Env: []string{
			"CAPTURE_PASSWORD=" + capturePassword,
			"CAPTURE_PATH=" + capturePath,
			"CAPTURE_COPY=" + captureCopy,
			"CAPTURE_ENV=" + captureEnv,
			"LLAMA_API_KEY=${PASSWORD}",
		},
	}, logger, logger)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	t.Cleanup(func() { _ = p.Stop(testStopTimeout) })

	readCapture := func(name string) string {
		t.Helper()
		data, err := os.ReadFile(name)
		if err != nil {
			t.Fatalf("reading capture %s: %v", name, err)
		}
		return strings.TrimSpace(string(data))
	}

	start := func() (string, string) {
		t.Helper()
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if err := p.EnsureReady(ctx, 10*time.Second); err != nil {
			t.Fatalf("EnsureReady: %v", err)
		}
		password := readCapture(capturePassword)
		if !regexp.MustCompile(`^[A-Za-z0-9]{32}$`).MatchString(password) {
			t.Fatalf("captured password %q is not 32 alphanumeric characters", password)
		}
		if got := readCapture(captureEnv); got != password {
			t.Errorf("LLAMA_API_KEY = %q, want %q", got, password)
		}
		if got := readCapture(captureCopy); got != password {
			t.Errorf("password file content = %q, want %q", got, password)
		}
		keyFile := readCapture(capturePath)
		if _, err := os.Stat(keyFile); err != nil {
			t.Errorf("password file %s missing while running: %v", keyFile, err)
		}
		mu.Lock()
		gotBearer, gotAPIKey := bearer, apiKey
		mu.Unlock()
		if gotBearer != "Bearer "+password {
			t.Errorf("upstream Authorization = %q, want %q", gotBearer, "Bearer "+password)
		}
		if gotAPIKey != password {
			t.Errorf("upstream X-Api-Key = %q, want %q", gotAPIKey, password)
		}
		return password, keyFile
	}

	firstPassword, firstFile := start()
	if err := p.Stop(testStopTimeout); err != nil {
		t.Fatalf("Stop: %v", err)
	}
	if _, err := os.Stat(firstFile); !os.IsNotExist(err) {
		t.Errorf("password file %s still exists after stop: %v", firstFile, err)
	}

	secondPassword, secondFile := start()
	if secondPassword == firstPassword {
		t.Error("password did not change across a restart")
	}
	if err := p.Stop(testStopTimeout); err != nil {
		t.Fatalf("Stop after restart: %v", err)
	}
	if _, err := os.Stat(secondFile); !os.IsNotExist(err) {
		t.Errorf("password file %s still exists after stop: %v", secondFile, err)
	}
}
