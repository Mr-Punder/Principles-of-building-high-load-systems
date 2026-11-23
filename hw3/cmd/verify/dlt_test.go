package main

import (
	"encoding/json"
	"testing"

	"github.com/twmb/franz-go/pkg/kgo"
	"highload/hw3/internal/event"
)

func TestDecodeDLT(t *testing.T) {
	e := event.New("user", 1)
	e.Payload = json.RawMessage(`{"poison":true}`)
	body, _ := json.Marshal(e)
	headers := []kgo.RecordHeader{{Key: "error", Value: []byte("poison")}, {Key: "source-topic", Value: []byte("events")}, {Key: "source-partition", Value: []byte("0")}, {Key: "source-offset", Value: []byte("0")}}
	r := &kgo.Record{Value: body, Headers: headers}
	got, err := decodeDLT(r)
	if err != nil || got.ID != e.EventID || !got.Poison {
		t.Fatalf("got %+v, err=%v", got, err)
	}
	for _, tt := range []struct{ key, value string }{
		{"error", ""}, {"source-topic", "wrong"}, {"source-partition", "-1"}, {"source-partition", "3"}, {"source-partition", "bad"}, {"source-offset", "-1"}, {"source-offset", ""},
	} {
		t.Run(tt.key+"="+tt.value, func(t *testing.T) {
			bad := *r
			bad.Headers = append([]kgo.RecordHeader(nil), headers...)
			for i := range bad.Headers {
				if bad.Headers[i].Key == tt.key {
					bad.Headers[i].Value = []byte(tt.value)
				}
			}
			if _, err := decodeDLT(&bad); err == nil {
				t.Fatal("invalid headers accepted")
			}
		})
	}
	for _, bad := range []*kgo.Record{{Value: body}, {Value: []byte("invalid"), Headers: headers}, {Value: []byte(`{}`), Headers: headers}} {
		if _, err := decodeDLT(bad); err == nil {
			t.Fatal("invalid DLT record accepted")
		}
	}
}
