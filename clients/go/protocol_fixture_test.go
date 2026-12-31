package client

import (
	"encoding/json"
	"os"
	"reflect"
	"testing"
)

func TestSharedMessageCreateFixture(t *testing.T) {
	raw, err := os.ReadFile("../protocol-fixtures/message_create.json")
	if err != nil {
		t.Fatal(err)
	}
	var fixture struct {
		Op   string            `json:"op"`
		ID   string            `json:"id"`
		Data MessageCreateData `json:"data"`
	}
	if err := json.Unmarshal(raw, &fixture); err != nil {
		t.Fatal(err)
	}
	if fixture.Op != "message_create" || fixture.ID == "" {
		t.Fatalf("fixture envelope = %s/%s", fixture.Op, fixture.ID)
	}
	encoded, err := json.Marshal(fixture.Data)
	if err != nil {
		t.Fatal(err)
	}
	var got any
	if err := json.Unmarshal(encoded, &got); err != nil {
		t.Fatal(err)
	}
	var expected struct {
		Data any `json:"data"`
	}
	if err := json.Unmarshal(raw, &expected); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(got, expected.Data) {
		t.Fatalf("message_create data differs from shared fixture:\n got: %#v\nwant: %#v", got, expected.Data)
	}
}

func TestSharedConfigSyncStatusFixture(t *testing.T) {
	raw, err := os.ReadFile("../protocol-fixtures/config_sync_status.json")
	if err != nil {
		t.Fatal(err)
	}
	var fixture struct {
		Op   string            `json:"op"`
		ID   string            `json:"id"`
		Data GatewayConfigSync `json:"data"`
	}
	if err := json.Unmarshal(raw, &fixture); err != nil {
		t.Fatal(err)
	}
	if fixture.Op != "config_sync" || fixture.ID != "status-request-1" || fixture.Data.Session == nil {
		t.Fatalf("config_sync fixture did not decode its correlated session status: %+v", fixture)
	}
	if fixture.Data.Session.SessionID != "sess_0123456789abcdef0123456789abcdef" ||
		fixture.Data.Session.LatencyMillis != 42 || fixture.Data.Session.Draining {
		t.Fatalf("session status decoded incorrectly: %+v", fixture.Data.Session)
	}
	encoded, err := json.Marshal(fixture.Data)
	if err != nil {
		t.Fatal(err)
	}
	var got any
	if err := json.Unmarshal(encoded, &got); err != nil {
		t.Fatal(err)
	}
	var expected struct {
		Data any `json:"data"`
	}
	if err := json.Unmarshal(raw, &expected); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(got, expected.Data) {
		t.Fatalf("config_sync data differs from shared fixture:\n got: %#v\nwant: %#v", got, expected.Data)
	}
}
