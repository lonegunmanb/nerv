package spi_test

import (
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/lonegunmanb/nerv/internal/protocol"
	"github.com/lonegunmanb/nerv/internal/spi"
)

func validTaskRequest() spi.TaskRequest {
	const opID = "task-op-1"
	return spi.TaskRequest{
		OperationID: opID,
		Provider:    "provider.nib",
		TaskType:    "nib_go_eval",
		Execution:   spi.ExecutionComplexOffload,
		PayloadJSON: []byte(`{"code":"package main"}`),
		Causal: protocol.CausalEnvelope{
			ResourceKey:      "res-1",
			EventID:          "evt-1",
			OperationID:      opID,
			PlanRevision:     "rev-1",
			SnapshotRevision: 1,
			AuthzEpoch:       1,
		},
	}
}

func TestTaskRequestValidate(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name    string
		mutate  func(*spi.TaskRequest)
		wantErr bool
	}{
		{name: "zero timeout", mutate: func(r *spi.TaskRequest) { r.Timeout = 0 }, wantErr: false},
		{name: "max timeout", mutate: func(r *spi.TaskRequest) { r.Timeout = spi.MaxTaskTimeout }, wantErr: false},
		{name: "over max timeout", mutate: func(r *spi.TaskRequest) { r.Timeout = spi.MaxTaskTimeout + time.Second }, wantErr: true},
		{name: "negative timeout", mutate: func(r *spi.TaskRequest) { r.Timeout = -time.Second }, wantErr: true},
		{name: "operation mismatch", mutate: func(r *spi.TaskRequest) { r.OperationID = "other" }, wantErr: true},
		{name: "blank provider", mutate: func(r *spi.TaskRequest) { r.Provider = " " }, wantErr: true},
		{name: "blank task type", mutate: func(r *spi.TaskRequest) { r.TaskType = "" }, wantErr: true},
		{name: "invalid payload json", mutate: func(r *spi.TaskRequest) { r.PayloadJSON = []byte("{broken") }, wantErr: true},
		{name: "empty payload is allowed", mutate: func(r *spi.TaskRequest) { r.PayloadJSON = nil }, wantErr: false},
		{name: "pure network io rejected", mutate: func(r *spi.TaskRequest) { r.Execution = spi.ExecutionPureNetworkIO }, wantErr: true},
		{name: "unknown execution rejected", mutate: func(r *spi.TaskRequest) { r.Execution = spi.ExecutionClass("other") }, wantErr: true},
		{name: "causal invalid", mutate: func(r *spi.TaskRequest) { r.Causal.OperationID = "" }, wantErr: true},
	}
	for _, tc := range cases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			req := validTaskRequest()
			tc.mutate(&req)
			err := req.Validate()
			if tc.wantErr && err == nil {
				t.Fatalf("Validate() = nil, want error")
			}
			if !tc.wantErr && err != nil {
				t.Fatalf("Validate() = %v, want nil", err)
			}
		})
	}
}

func TestTaskRequestEffectiveTimeout(t *testing.T) {
	t.Parallel()
	if got := (spi.TaskRequest{}).EffectiveTimeout(); got != 120*time.Second {
		t.Fatalf("EffectiveTimeout() = %s, want 120s", got)
	}
	if got := (spi.TaskRequest{Timeout: spi.MaxTaskTimeout}).EffectiveTimeout(); got != spi.MaxTaskTimeout {
		t.Fatalf("EffectiveTimeout() = %s, want %s", got, spi.MaxTaskTimeout)
	}
	if got := (spi.TaskRequest{Timeout: 5 * time.Second}).EffectiveTimeout(); got != 5*time.Second {
		t.Fatalf("EffectiveTimeout() = %s, want 5s", got)
	}
	if !strings.Contains(spi.ErrNibRequired.Error(), "nib") {
		t.Fatalf("ErrNibRequired = %v, unexpected", spi.ErrNibRequired)
	}
	if !errors.Is(spi.ErrNibRequired, spi.ErrNibRequired) {
		t.Fatalf("ErrNibRequired is not self-identifiable")
	}
}
