package main

import (
	"bytes"
	"reflect"
	"strings"
	"testing"
)

func check(expected, sink, dlt []reference) report {
	a := newAuditor()
	for _, e := range expected {
		a.addExpected(e)
	}
	for _, e := range sink {
		a.addSink(e)
	}
	for _, e := range dlt {
		a.addDLT(e)
	}
	return a.finish(true, 0, 0)
}

func TestAudit(t *testing.T) {
	one := reference{ID: "1", UserID: "user", Seq: 1}
	two := reference{ID: "2", UserID: "user", Seq: 2}
	three := reference{ID: "3", UserID: "user", Seq: 3}
	poison := two
	poison.Poison = true
	other := reference{ID: "other", UserID: "other-user", Seq: 1}
	corrupt := two
	corrupt.Seq = 8
	for _, tt := range []struct {
		name                               string
		expected, sink, dlt                []reference
		missing, invalid, order, dltUnique int64
		complete                           bool
	}{
		{"in order", []reference{one, two, three}, []reference{one, two, three}, nil, 0, 0, 0, 0, true},
		{"middle missing", []reference{one, two, three}, []reference{one, three}, nil, 1, 0, 0, 0, false},
		{"tail missing", []reference{one, two, three}, []reference{one, two}, nil, 1, 0, 0, 0, false},
		{"entire user missing", []reference{one, two, other}, []reference{other}, nil, 2, 0, 0, 0, false},
		{"poison accounted in DLT", []reference{one, poison, three}, []reference{one, three}, []reference{poison}, 0, 0, 0, 1, true},
		{"poison missing", []reference{one, poison}, []reference{one}, nil, 1, 0, 0, 0, false},
		{"DLT redelivery", []reference{one, poison}, []reference{one}, []reference{poison, poison}, 0, 0, 0, 1, true},
		{"poison in sink", []reference{one, poison}, []reference{one, poison}, nil, 1, 1, 0, 0, false},
		{"normal event in DLT", []reference{one, two}, []reference{one}, []reference{two}, 1, 1, 0, 0, false},
		{"nonadjacent inversions", []reference{one, two, three}, []reference{three, one, two}, nil, 0, 0, 2, 0, true},
		{"users independent", []reference{one, two, other}, []reference{one, two, other}, nil, 0, 0, 0, 0, true},
		{"wrong seq with known UUID", []reference{one, two}, []reference{one, corrupt}, nil, 1, 1, 0, 0, false},
		{"unknown UUID", []reference{one}, []reference{one, other}, nil, 0, 1, 0, 0, false},
		{"sink UUID duplicated", []reference{one}, []reference{one, one}, nil, 0, 1, 0, 0, false},
		{"journal UUID duplicated", []reference{one, one}, []reference{one}, nil, 0, 1, 0, 0, false},
		{"gap in producer journal", []reference{one, three}, []reference{one, three}, nil, 1, 0, 0, 0, false},
		{"empty run", nil, nil, nil, 0, 0, 0, 0, false},
	} {
		t.Run(tt.name, func(t *testing.T) {
			r := check(tt.expected, tt.sink, tt.dlt)
			if r.Missing != tt.missing || r.Invalid != tt.invalid || r.OrderViolations != tt.order || r.DLTUnique != tt.dltUnique || r.DLTRecords != int64(len(tt.dlt)) || r.Complete != tt.complete {
				t.Fatalf("unexpected report: %+v", r)
			}
		})
	}
}

func TestDLTDuplicateStillValidated(t *testing.T) {
	e := reference{ID: "id", UserID: "u", Seq: 1, Poison: true}
	corrupt := e
	corrupt.UserID = "different"
	r := check([]reference{e}, nil, []reference{e, corrupt})
	if r.Invalid != 1 || r.DLTUnique != 1 || r.Complete {
		t.Fatalf("corrupt repeated UUID accepted: %+v", r)
	}
}

func TestDuplicateUserSequence(t *testing.T) {
	a := reference{ID: "a", UserID: "u", Seq: 1}
	b := a
	b.ID = "b"
	r := check([]reference{a, b}, []reference{a, b}, nil)
	if r.Invalid != 1 || r.Complete {
		t.Fatalf("duplicate seq accepted: %+v", r)
	}
}

func TestLargeGapAndDeterministicUserOrder(t *testing.T) {
	a := reference{ID: "a", UserID: "a", Seq: 1}
	z := reference{ID: "z", UserID: "z", Seq: 1000000000}
	r := check([]reference{z, a}, []reference{z, a}, nil)
	if r.Missing != 999999999 || len(r.Users[1].MissingPreview) != 20 || r.Users[0].UserID != "a" {
		t.Fatalf("unexpected report: %+v", r)
	}
	if !reflect.DeepEqual(r.Users[1].MissingPreview, []int64{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20}) {
		t.Fatal(r.Users[1].MissingPreview)
	}
}

func TestSnapshotStateAndDedupCounter(t *testing.T) {
	for _, tt := range []struct {
		name     string
		stable   bool
		pending  int64
		complete bool
	}{
		{"stable", true, 0, true}, {"changing data", false, 0, false}, {"producer has pending deliveries", true, 1, false},
	} {
		t.Run(tt.name, func(t *testing.T) {
			a := newAuditor()
			e := reference{ID: "1", UserID: "u", Seq: 1}
			a.addExpected(e)
			a.addSink(e)
			r := a.finish(tt.stable, tt.pending, 7)
			if r.Complete != tt.complete || r.Duplicates != 7 || r.Stable != tt.stable || r.PendingProducer != tt.pending {
				t.Fatal(r)
			}
		})
	}
}

func TestExitStatusForOrderingExperiment(t *testing.T) {
	r := report{Complete: true, Stable: true, OrderViolations: 3}
	if resultError(r, "user_id") == nil {
		t.Fatal("ordering violations should fail keyed run")
	}
	if err := resultError(r, "none"); err != nil {
		t.Fatal(err)
	}
	r.Complete = false
	r.Missing = 1
	if resultError(r, "none") == nil {
		t.Fatal("unkeyed mode must still fail on loss")
	}
}

func TestReportOutput(t *testing.T) {
	var output bytes.Buffer
	printReport(&output, report{Expected: 3, Sink: 2, DLTUnique: 1, DLTRecords: 2, Duplicates: 4, Stable: true, Complete: true, Users: []userReport{{UserID: "u", Expected: 3, Sink: 2, DLT: 1}}})
	for _, value := range []string{"user=u expected=3 sink=2 dlt=1 missing=0", "TOTAL expected=3 sink=2 dlt_unique=1 dlt_records=2 duplicates_discarded=4", "snapshot_stable=true complete=true"} {
		if !strings.Contains(output.String(), value) {
			t.Errorf("missing %q in %s", value, output.String())
		}
	}
}
