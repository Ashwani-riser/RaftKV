package kv

import (
	"reflect"
	"testing"
)

func TestEncodeDecodeCommand(t *testing.T) {
	tests := []struct {
		name    string
		command Command
	}{
		{
			name: "PUT",
			command: Command{
				Op:       OpPut,
				Key:      "name",
				Value:    "Ashwani",
				ClientID: "client-1",
				Seq:      1,
			},
		},
		{
			name: "DELETE",
			command: Command{
				Op:       OpDelete,
				Key:      "name",
				ClientID: "client-1",
				Seq:      2,
			},
		},
		{
			name: "GET",
			command: Command{
				Op:       OpGet,
				Key:      "name",
				ClientID: "client-1",
				Seq:      3,
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			data, err := EncodeCommand(tt.command)
			if err != nil {
				t.Fatal(err)
			}

			got, err := DecodeCommand(data)
			if err != nil {
				t.Fatal(err)
			}

			if !reflect.DeepEqual(got, tt.command) {
				t.Fatalf("expected %+v, got %+v", tt.command, got)
			}
		})
	}
}

func TestEncodeCommandRejectsInvalidInput(t *testing.T) {
	tests := []struct {
		name    string
		command Command
	}{
		{
			name: "empty key",
			command: Command{
				Op: OpPut, ClientID: "client-1", Seq: 1,
			},
		},
		{
			name: "empty client ID",
			command: Command{
				Op: OpPut, Key: "name", Seq: 1,
			},
		},
		{
			name: "zero sequence",
			command: Command{
				Op: OpPut, Key: "name", ClientID: "client-1",
			},
		},
		{
			name: "invalid operation",
			command: Command{
				Op: "INVALID", Key: "name",
				ClientID: "client-1", Seq: 1,
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if _, err := EncodeCommand(tt.command); err == nil {
				t.Fatal("expected validation error")
			}
		})
	}
}

func TestDecodeCommandRejectsInvalidJSON(t *testing.T) {
	if _, err := DecodeCommand([]byte("{invalid json")); err == nil {
		t.Fatal("expected JSON decoding error")
	}
}
