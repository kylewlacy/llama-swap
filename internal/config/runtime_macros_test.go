package config

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestConfig_RuntimePasswordMacrosStayDeferred(t *testing.T) {
	content := `
models:
  model1:
    cmd: server --port ${PORT} --api-key ${PASSWORD} --api-key-file ${PASSWORD_FILE}
    cmdStop: kill ${PID} ${PASSWORD} ${PASSWORD_FILE}
    env:
      - "LLAMA_API_KEY=${PASSWORD}"
      - "KEY_FILE=${PASSWORD_FILE}"
    proxy: http://localhost:${PORT}
    checkEndpoint: /health/${PASSWORD}
    upstreamPassword: "${PASSWORD}"
`

	cfg, err := LoadConfigFromReader(strings.NewReader(content))
	require.NoError(t, err)

	model := cfg.Models["model1"]
	assert.Contains(t, model.Cmd, "--api-key ${PASSWORD}")
	assert.Contains(t, model.Cmd, "--api-key-file ${PASSWORD_FILE}")
	assert.Contains(t, model.CmdStop, "${PID}")
	assert.Contains(t, model.CmdStop, "${PASSWORD}")
	assert.Contains(t, model.CmdStop, "${PASSWORD_FILE}")
	assert.Equal(t, []string{"LLAMA_API_KEY=${PASSWORD}", "KEY_FILE=${PASSWORD_FILE}"}, model.Env)
	assert.Equal(t, "/health/${PASSWORD}", model.CheckEndpoint)
	assert.Equal(t, "${PASSWORD}", model.UpstreamPassword)
}

func TestConfig_RuntimePasswordMacroValidation(t *testing.T) {
	tests := []struct {
		name        string
		content     string
		expectedErr string
	}{
		{
			name: "macro named PASSWORD is reserved",
			content: `
models:
  model1:
    macros:
      PASSWORD: secret
    cmd: server
`,
			expectedErr: "macro name 'PASSWORD' is reserved",
		},
		{
			name: "macro named PASSWORD_FILE is reserved",
			content: `
macros:
  PASSWORD_FILE: /tmp/key
models:
  model1:
    cmd: server
`,
			expectedErr: "macro name 'PASSWORD_FILE' is reserved",
		},
		{
			name: "PASSWORD outside runtime fields is rejected",
			content: `
models:
  model1:
    cmd: server
    proxy: http://localhost:8080
    metadata:
      key: "${PASSWORD}"
`,
			expectedErr: "unknown macro '${PASSWORD}'",
		},
		{
			name: "PASSWORD_FILE in upstreamPassword is rejected",
			content: `
models:
  model1:
    cmd: server
    proxy: http://localhost:8080
    upstreamPassword: "${PASSWORD_FILE}"
`,
			expectedErr: "unknown macro '${PASSWORD_FILE}'",
		},
		{
			name: "PASSWORD_FILE in proxy is rejected",
			content: `
models:
  model1:
    cmd: server
    proxy: "http://localhost:8080/${PASSWORD_FILE}"
`,
			expectedErr: "unknown macro '${PASSWORD_FILE}'",
		},
		{
			name: "PASSWORD in global field is rejected",
			content: `
apiKeys:
  - "${PASSWORD}"
models:
  model1:
    cmd: server
    proxy: http://localhost:8080
`,
			expectedErr: "unknown macro '${PASSWORD}'",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := LoadConfigFromReader(strings.NewReader(tt.content))
			require.Error(t, err)
			assert.Contains(t, err.Error(), tt.expectedErr)
		})
	}
}

func TestConfig_RuntimeMacroValuesExpand(t *testing.T) {
	values := RuntimeMacroValues{Password: "abc123", PasswordFile: "/tmp/key"}

	assert.Equal(t,
		"server --api-key abc123 --api-key-file /tmp/key",
		values.Expand("server --api-key ${PASSWORD} --api-key-file ${PASSWORD_FILE}"),
	)
	assert.Equal(t, "keep ${PORT} ${PID}", values.Expand("keep ${PORT} ${PID}"))
}

func TestConfig_RedactedYAML_RedactsUpstreamPassword(t *testing.T) {
	const secret = "hunter2-literal-upstream-password"
	content := `
models:
  model1:
    cmd: server --port ${PORT}
    upstreamPassword: "` + secret + `"
`

	cfg, err := LoadConfigFromReader(strings.NewReader(content))
	require.NoError(t, err)

	out, found, err := cfg.RedactedYAML("models.model1")
	require.NoError(t, err)
	require.True(t, found)
	assert.NotContains(t, out, secret)
	assert.Contains(t, out, "upstreamPassword: '"+RedactedPlaceholder+"'")
}
