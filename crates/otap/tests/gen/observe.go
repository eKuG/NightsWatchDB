package main

import (
	"fmt"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/open-telemetry/otel-arrow/go/pkg/record_message"
)

// observer collects the producer's schema events so the generator can print
// them next to each message.
type observer struct{ events []string }

func (o *observer) add(f string, a ...any) { o.events = append(o.events, fmt.Sprintf(f, a...)) }

func (o *observer) OnNewField(rec, path string) { o.add("new field %s.%s", rec, path) }
func (o *observer) OnDictionaryUpgrade(rec, path string, prev, next arrow.DataType, card, total uint64) {
	o.add("dict upgrade %s.%s %v -> %v (card %d)", rec, path, prev, next, card)
}
func (o *observer) OnDictionaryOverflow(rec, path string, card, total uint64) {
	o.add("dict overflow to plain %s.%s (card %d)", rec, path, card)
}
func (o *observer) OnSchemaUpdate(rec string, old, next *arrow.Schema) {
	o.add("schema update %s", rec)
}
func (o *observer) OnDictionaryReset(rec, path string, idx arrow.DataType, card, total uint64) {
	o.add("dict reset %s.%s (card %d)", rec, path, card)
}
func (o *observer) OnMetadataUpdate(rec, key string)                  {}
func (o *observer) OnRecord(arrow.Record, record_message.PayloadType) {}
