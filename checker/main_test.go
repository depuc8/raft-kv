package main

import (
	"testing"

	"github.com/anishathalye/porcupine"
)

func h(ops ...Op) History { return History{Ops: ops} }

func TestLinearizableHistory(t *testing.T) {
	// put(x,1) completes, then a concurrent get may see 1 or 2 while put(x,2) overlaps it
	hist := h(
		Op{Client: 0, Kind: "put", Key: "x", Value: "1", Call: 1, Return: 2, Ok: true},
		Op{Client: 0, Kind: "put", Key: "x", Value: "2", Call: 3, Return: 6, Ok: true},
		Op{Client: 1, Kind: "get", Key: "x", Call: 4, Return: 5, Found: true, Result: "1"},
		Op{Client: 1, Kind: "cas", Key: "x", Expected: "2", Value: "3", Call: 7, Return: 8, Ok: true},
		Op{Client: 0, Kind: "get", Key: "x", Call: 9, Return: 10, Found: true, Result: "3"},
	)
	if res := porcupine.CheckOperations(kvModel, toOperations(hist)); !res {
		t.Fatal("expected linearizable")
	}
}

func TestStaleReadIsCaught(t *testing.T) {
	// get starts after put(x,2) returned but still sees 1
	hist := h(
		Op{Client: 0, Kind: "put", Key: "x", Value: "1", Call: 1, Return: 2, Ok: true},
		Op{Client: 0, Kind: "put", Key: "x", Value: "2", Call: 3, Return: 4, Ok: true},
		Op{Client: 1, Kind: "get", Key: "x", Call: 5, Return: 6, Found: true, Result: "1"},
	)
	if porcupine.CheckOperations(kvModel, toOperations(hist)) {
		t.Fatal("expected a violation")
	}
}

func TestDoubleAppliedCasIsCaught(t *testing.T) {
	// cas(a->b) succeeded, then put(x,a), then x reads b with no other writer: the cas applied twice
	hist := h(
		Op{Client: 0, Kind: "put", Key: "x", Value: "a", Call: 1, Return: 2, Ok: true},
		Op{Client: 1, Kind: "cas", Key: "x", Expected: "a", Value: "b", Call: 3, Return: 4, Ok: true},
		Op{Client: 0, Kind: "put", Key: "x", Value: "a", Call: 5, Return: 6, Ok: true},
		Op{Client: 0, Kind: "get", Key: "x", Call: 7, Return: 8, Found: true, Result: "b"},
	)
	if porcupine.CheckOperations(kvModel, toOperations(hist)) {
		t.Fatal("expected a violation")
	}
}

func TestUnknownWriteMayOrMayNotHappen(t *testing.T) {
	base := []Op{
		{Client: 0, Kind: "put", Key: "x", Value: "1", Call: 1, Return: 2, Ok: true},
		{Client: 1, Kind: "put", Key: "x", Value: "2", Call: 3, Return: 4, Unknown: true},
	}
	for _, seen := range []string{"1", "2"} {
		hist := h(append(base, Op{Client: 0, Kind: "get", Key: "x", Call: 5, Return: 6, Found: true, Result: seen})...)
		if !porcupine.CheckOperations(kvModel, toOperations(hist)) {
			t.Fatalf("reading %s after an unknown put should be allowed", seen)
		}
	}
}

func TestDeleteAndAbsentCas(t *testing.T) {
	hist := h(
		Op{Client: 0, Kind: "cas", Key: "x", ExpectAbsent: true, Value: "1", Call: 1, Return: 2, Ok: true},
		Op{Client: 0, Kind: "delete", Key: "x", Call: 3, Return: 4, Ok: true},
		Op{Client: 0, Kind: "delete", Key: "x", Call: 5, Return: 6, Ok: true}, // second delete cannot succeed
	)
	if porcupine.CheckOperations(kvModel, toOperations(hist)) {
		t.Fatal("expected a violation")
	}
}

func TestKeysAreIndependent(t *testing.T) {
	ops := toOperations(h(
		Op{Client: 0, Kind: "put", Key: "a", Value: "1", Call: 1, Return: 2},
		Op{Client: 0, Kind: "put", Key: "b", Value: "1", Call: 3, Return: 4},
	))
	if got := len(kvModel.Partition(ops)); got != 2 {
		t.Fatalf("expected 2 partitions, got %d", got)
	}
}
