package transport

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"dlsm/internal/protocol"
)

func TestNetworkFilters(t *testing.T) {
	var rules Rules
	arm(t, &rules, `{
	 "action":"DROP_RESPONSE","direction":"RESPONSE","sourceNodeId":"storage-2","targetNodeId":"storage-4",
	 "requestId":"get-1","messageType":"REPLICATION_PREPARE","epoch":1,"partitionId":0,
	 "operationId":{"partitionId":0,"epoch":1,"partitionSequence":1}
	}`)
	msg := get()
	msg.MessageType = protocol.ReplicationPrepare
	msg.OperationID = &protocol.OperationID{Epoch: 1, PartitionSequence: 1}
	for _, change := range []func(*protocol.Request){
		func(m *protocol.Request) { m.SourceNodeID = "storage-1" },
		func(m *protocol.Request) { m.TargetNodeID = "storage-1" },
		func(m *protocol.Request) { m.Epoch = 2 },
		func(m *protocol.Request) { m.PartitionID = 1 },
		func(m *protocol.Request) { m.OperationID = nil },
		func(m *protocol.Request) { m.OperationID = &protocol.OperationID{Epoch: 1, PartitionSequence: 2} },
		func(m *protocol.Request) { m.MessageType = protocol.ReplicationCommit },
		func(m *protocol.Request) { m.RequestID = "other" },
	} {
		wrong := msg
		change(&wrong)
		if a := rules.hit(wrong, response, ""); a.action != "" {
			t.Fatalf("unexpected hit %+v", wrong)
		}
	}
	if rules.hit(msg, request, "").action != "" || rules.Get("test").Hits != 0 {
		t.Fatal("wrong phase or fields")
	}
	if rules.hit(msg, response, "").action != DropResponse {
		t.Fatal("missing hit")
	}
}

func TestInvalidRuleDoesNotReplace(t *testing.T) {
	var rules Rules
	arm(t, &rules, `{"action":"REJECT"}`)
	for _, body := range []string{
		`{"action":"REJECT","requestID":"name"}`, `{"action":"REJECT","requesId":"name"}`, `{"action":"REJECT","direction":"RESPONSE"}`,
		`{"action":"DELAY_REQUEST"}`, `{"action":"REJECT","delayMs":100}`, `{"action":"REJECT","partitionId":16}`,
		`{"action":"REJECT","operationId":{"epoch":1,"partitionSequence":1}}`, `{"action":"REJECT","epoch":null}`,
		`{"action":"REJECT","messageType":"unknown"}`, `{"action":"REJECT","afterHits":-1}`, `{"action":"REJECT","maxTriggers":0}`,
		`{"action":"REJECT","action":"DROP_REQUEST"}`, `{"action":"XX"}`, `{}{}`,
	} {
		if _, err := rules.Put("test", []byte(body)); err == nil {
			t.Error("accepted", body)
		}
	}
	if rules.hit(get(), request, "").action != Reject {
		t.Fatal("valid rule lost")
	}
}

func TestConcurrentHitsAndDelayCleanup(t *testing.T) {
	var rules Rules
	arm(t, &rules, `{"action":"DELAY_REQUEST","afterHits":10,"maxTriggers":5,"delayMs":30000}`)
	var group sync.WaitGroup
	var triggered atomic.Int32
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	var allHit sync.WaitGroup
	allHit.Add(100)
	for range 100 {
		group.Go(func() {
			a := rules.hit(get(), request, "")
			allHit.Done()
			if a.action == DelayRequest {
				triggered.Add(1)
				if err := a.wait(ctx); err != nil {
					t.Error(err)
				}
			}
		})
	}
	allHit.Wait()
	st := rules.Get("test")
	arm(t, &rules, `{"action":"REJECT"}`)
	group.Wait()
	if triggered.Load() != 5 || st.Hits != 100 || st.TriggerCount != 5 || rules.Get("test").Hits != 0 {
		t.Fatal(st, triggered.Load())
	}
	rules.DeleteAll()
	if rules.Get("test").State != "UNKNOWN" {
		t.Fatal("rule not cleared")
	}
}

func TestNetworkStatusOwnsPointers(t *testing.T) {
	var rules Rules
	arm(t, &rules, `{"action":"DROP_RESPONSE","partitionId":0,"epoch":1,"operationId":{"partitionId":0,"epoch":1,"partitionSequence":1}}`)
	msg := get()
	msg.OperationID = &protocol.OperationID{Epoch: 1, PartitionSequence: 1}
	rules.hit(msg, response, protocol.CodeCommitted)
	msg.OperationID.PartitionSequence++
	st := rules.Get("test")
	if st.LastOperationID == nil || st.LastOperationID.PartitionSequence != 1 {
		t.Fatal(st.Counters)
	}
	st.LastOperationID.PartitionSequence++
	st.OperationID.PartitionSequence++
	*st.Epoch = 2
	*st.PartitionID = 2
	st = rules.Get("test")
	if st.LastOperationID.PartitionSequence != 1 || st.OperationID.PartitionSequence != 1 || *st.Epoch != 1 || *st.PartitionID != 0 {
		t.Fatal(st)
	}
}

func TestDeleteWakesDelayedResponses(t *testing.T) {
	for _, all := range []bool{false, true} {
		var rules Rules
		arm(t, &rules, `{"action":"DELAY_RESPONSE","delayMs":30000}`)
		a := rules.hit(get(), response, protocol.CodeOK)
		if a.action != DelayResponse || a.deleted == nil {
			t.Fatal("missing response delay")
		}
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		done := make(chan error, 1)
		go func() { done <- a.wait(ctx) }()
		if all {
			rules.DeleteAll()
		} else if !rules.Delete("test") {
			t.Error("missing token")
		}
		if err := <-done; err != nil || rules.Get("test").State != "UNKNOWN" {
			t.Errorf("delay remained after deletion: %v", err)
		}
		cancel()
	}
}
