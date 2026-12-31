package config

import (
	"encoding/base64"
	"encoding/json"
	"fmt"
	"maps"
	"strings"
	"testing"
	"time"
)

func env(m map[string]string) func(string) (string, bool) {
	return func(k string) (string, bool) { v, ok := m[k]; return v, ok }
}

func testKey() string {
	k := make([]byte, EncryptionKeySize)
	for i := range k {
		k[i] = byte(i + 1)
	}
	return base64.StdEncoding.EncodeToString(k)
}

func TestProductionRequiresEncryptionKey(t *testing.T) {
	_, err := LoadFrom(env(nil))
	if err == nil || !strings.Contains(err.Error(), EnvEncryptionKey) {
		t.Fatalf("expected missing key error, got %v", err)
	}
}

func TestProductionWithKeyUsesDefaults(t *testing.T) {
	cfg, err := LoadFrom(env(map[string]string{EnvEncryptionKey: testKey()}))
	if err != nil {
		t.Fatal(err)
	}
	if !cfg.IsProduction() || cfg.HTTPAddr != "127.0.0.1:8080" || cfg.WebhookPoolSize != 3 ||
		cfg.MessageRetention != 168*time.Hour || cfg.DeliveryWorkers != 8 || cfg.MasterKeyMode != "ephemeral" ||
		cfg.ResumeWindow != 6*time.Hour || cfg.SessionRetention != 6*time.Hour || cfg.WebsocketMaxConnections != 1000 ||
		cfg.VacuumInterval != 24*time.Hour || cfg.VacuumMinFreePages != 1000 || cfg.VacuumMinFreePercent != 20 {
		t.Fatalf("unexpected defaults: %+v", cfg)
	}
	if len(cfg.EncryptionKey) != EncryptionKeySize {
		t.Fatal("key not decoded")
	}
}

func TestDevelopmentAllowsMissingKey(t *testing.T) {
	cfg, err := LoadFrom(env(map[string]string{EnvEnv: "development"}))
	if err != nil {
		t.Fatal(err)
	}
	if cfg.IsProduction() {
		t.Fatal("expected non-production")
	}
}

func TestEmptyValuesCountAsUnset(t *testing.T) {
	cfg, err := LoadFrom(env(map[string]string{EnvEnv: "development", EnvHTTPAddr: "   "}))
	if err != nil {
		t.Fatal(err)
	}
	if cfg.HTTPAddr != "127.0.0.1:8080" {
		t.Fatalf("got %q", cfg.HTTPAddr)
	}
}

func TestInvalidValuesAreAllReported(t *testing.T) {
	_, err := LoadFrom(env(map[string]string{
		EnvEnv:                 "development",
		EnvHeartbeatInterval:   "soon",
		EnvWebhookPoolSize:     "many",
		EnvWebsocketEnabled:    "maybe",
		EnvLogLevel:            "loud",
		EnvLogFormat:           "console",
		EnvDeliveryMaxAttempts: "0",
	}))
	if err == nil {
		t.Fatal("expected error")
	}
	for _, want := range []string{EnvHeartbeatInterval, EnvWebhookPoolSize, EnvWebsocketEnabled, EnvLogLevel, EnvLogFormat} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("error does not mention %s: %v", want, err)
		}
	}
}

func TestValidationRules(t *testing.T) {
	base := map[string]string{EnvEnv: "development"}
	cases := map[string]map[string]string{
		"timeout not above interval":        {EnvHeartbeatInterval: "30s", EnvHeartbeatTimeout: "30s"},
		"zero retention":                    {EnvMessageRetention: "0s"},
		"zero resume window":                {EnvResumeWindow: "0s"},
		"zero session retention":            {EnvSessionRetention: "0s"},
		"zero global websocket connections": {EnvWebsocketMaxConns: "0"},
		"zero delivery retention":           {EnvDeliveryRetention: "0s"},
		"zero backup interval":              {EnvBackupInterval: "0s"},
		"bad master key mode":               {EnvMasterKeyMode: "persistent"},
		"bad env":                           {EnvEnv: "staging"},
		"bad address":                       {EnvHTTPAddr: "8080"},
		"bad port":                          {EnvHTTPAddr: "127.0.0.1:99999"},
		"pool too large":                    {EnvWebhookPoolSize: "16"},
		"pool zero":                         {EnvWebhookPoolSize: "0"},
		"workers zero":                      {EnvDeliveryWorkers: "0"},
		"cache zero":                        {EnvCacheMaxEntries: "0"},
		"lease not above interval":          {EnvHeartbeatInterval: "30s", EnvOwnershipLease: "30s"},
		"packet too small":                  {EnvWebsocketMaxPacket: "100"},
		"packet too large":                  {EnvWebsocketMaxPacket: "99999999"},
	}
	for name, override := range cases {
		t.Run(name, func(t *testing.T) {
			m := map[string]string{}
			maps.Copy(m, base)
			maps.Copy(m, override)
			if _, err := LoadFrom(env(m)); err == nil {
				t.Fatal("expected validation error")
			}
		})
	}
}

func TestVacuumConfiguration(t *testing.T) {
	cfg, err := LoadFrom(env(map[string]string{EnvEnv: "development", EnvVacuumInterval: "0s"}))
	if err != nil || cfg.VacuumInterval != 0 {
		t.Fatalf("zero interval should disable vacuum: cfg=%+v err=%v", cfg, err)
	}
	for _, values := range []map[string]string{
		{EnvEnv: "development", EnvVacuumInterval: "-1s"},
		{EnvEnv: "development", EnvVacuumMinFreePages: "0"},
		{EnvEnv: "development", EnvVacuumMinFreePercent: "0"},
		{EnvEnv: "development", EnvVacuumMinFreePercent: "101"},
	} {
		if _, err := LoadFrom(env(values)); err == nil {
			t.Errorf("invalid vacuum config accepted: %v", values)
		}
	}
}

func TestEncryptionKeyValidation(t *testing.T) {
	bad := map[string]string{
		"placeholder": "LOAD_FROM_SECURE_SECRET",
		"too short":   base64.StdEncoding.EncodeToString([]byte("short")),
		"all same":    base64.StdEncoding.EncodeToString(make([]byte, 32)),
		"not base64":  "%%%%",
		"31 bytes":    base64.StdEncoding.EncodeToString(make([]byte, 31)),
		"33 bytes":    base64.StdEncoding.EncodeToString([]byte(strings.Repeat("ab", 16) + "c")),
	}
	for name, v := range bad {
		t.Run(name, func(t *testing.T) {
			_, err := LoadFrom(env(map[string]string{EnvEncryptionKey: v}))
			if err == nil {
				t.Fatal("expected error")
			}
			if strings.Contains(err.Error(), v) && len(v) > 8 {
				t.Fatalf("error leaks key value: %v", err)
			}
			if strings.Contains(err.Error(), "required in production") {
				t.Fatalf("rejected key should not also be reported as missing: %v", err)
			}
		})
	}
}

func TestSecretIsNeverRevealed(t *testing.T) {
	cfg, err := LoadFrom(env(map[string]string{EnvEncryptionKey: testKey()}))
	if err != nil {
		t.Fatal(err)
	}
	raw := testKey()
	outputs := []string{
		fmt.Sprint(cfg.EncryptionKey),
		fmt.Sprintf("%v", cfg.EncryptionKey),
		fmt.Sprintf("%+v", cfg),
		fmt.Sprintf("%#v", cfg.EncryptionKey),
	}
	j, err := json.Marshal(cfg)
	if err != nil {
		t.Fatal(err)
	}
	outputs = append(outputs, string(j))
	for _, out := range outputs {
		if strings.Contains(out, raw) {
			t.Fatalf("secret leaked: %s", out)
		}
	}
}

func TestTrustedProxiesParsing(t *testing.T) {
	cfg, err := LoadFrom(env(map[string]string{
		EnvEnv:            "development",
		EnvTrustedProxies: "10.0.0.0/8, 192.168.1.5 ,::1",
	}))
	if err != nil {
		t.Fatal(err)
	}
	if len(cfg.TrustedProxies) != 3 || cfg.TrustedProxies[1].String() != "192.168.1.5/32" || cfg.TrustedProxies[2].String() != "::1/128" {
		t.Fatalf("got %v", cfg.TrustedProxies)
	}
	for _, bad := range []string{"10.0.0.0/99", "not-an-ip"} {
		if _, err := LoadFrom(env(map[string]string{EnvEnv: "development", EnvTrustedProxies: bad})); err == nil {
			t.Errorf("%q accepted", bad)
		}
	}
}

func TestMasterKeySocketDefaultsAndDisable(t *testing.T) {
	cfg, err := LoadFrom(env(map[string]string{EnvEnv: "development"}))
	if err != nil || cfg.MasterKeySocket != "./data/master.sock" {
		t.Fatalf("default: %v %q", err, cfg.MasterKeySocket)
	}
	cfg, err = LoadFrom(env(map[string]string{EnvEnv: "development", EnvMasterKeySocket: "-"}))
	if err != nil || cfg.MasterKeySocket != MasterKeySocketDisabled {
		t.Fatalf("disable: %v %q", err, cfg.MasterKeySocket)
	}
}

func TestMessagePolicyConfiguration(t *testing.T) {
	cfg, err := LoadFrom(env(map[string]string{
		EnvEnv: "development", EnvMessageUserBurst: "8", EnvMessageUserWindow: "15s",
		EnvMessageGuildBurst: "120", EnvMessageChannelBurst: "30",
		EnvMessageBlockedTerms: "bad phrase, another",
	}))
	if err != nil {
		t.Fatal(err)
	}
	if cfg.MessageUserBurst != 8 || cfg.MessageUserWindow != 15*time.Second ||
		cfg.MessageGuildBurst != 120 || cfg.MessageChannelBurst != 30 ||
		strings.Join(cfg.MessageBlockedTerms, "|") != "bad phrase|another" {
		t.Fatalf("message policy config = %+v", cfg)
	}
	for _, values := range []map[string]string{
		{EnvEnv: "development", EnvMessageUserBurst: "0"},
		{EnvEnv: "development", EnvMessageChannelWindow: "0s"},
		{EnvEnv: "development", EnvMessageBlockedTerms: strings.Repeat("x", 101)},
	} {
		if _, err := LoadFrom(env(values)); err == nil {
			t.Errorf("invalid policy config accepted: %v", values)
		}
	}
}

func TestDiscordAPIBaseValidation(t *testing.T) {
	ok := func(env, base string) bool {
		_, err := LoadFrom(env2(map[string]string{EnvEnv: env, EnvEncryptionKey: testKey(), EnvDiscordAPIBase: base}))
		return err == nil
	}
	if !ok("production", "https://discord.com/api/v10") || !ok("development", "http://127.0.0.1:9999") {
		t.Fatal("valid bases rejected")
	}
	for _, bad := range []string{"http://discord.com/api", "ftp://x", "discord.com", "https://", "https://u:p@x.com/a", "https://x.com/a?token=1"} {
		if ok("production", bad) {
			t.Errorf("production accepted %q", bad)
		}
	}
	if _, err := LoadFrom(env(map[string]string{EnvEnv: "development", EnvWebhookProbeInterval: "0s"})); err == nil {
		t.Error("zero probe interval accepted")
	}
}

func env2(m map[string]string) func(string) (string, bool) { return env(m) }
