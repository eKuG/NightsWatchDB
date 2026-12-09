// Command otapgen rewrites ../fixtures: OTAP streams produced by the
// reference Go implementation, with the OTLP input and the reference
// consumer's output for every message.
package main

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"

	colarspb "github.com/open-telemetry/otel-arrow/go/api/experimental/arrow/v1"
	cfg "github.com/open-telemetry/otel-arrow/go/pkg/config"
	arrowrecord "github.com/open-telemetry/otel-arrow/go/pkg/otel/arrow_record"
	"go.opentelemetry.io/collector/pdata/plog"
	"go.opentelemetry.io/collector/pdata/plog/plogotlp"
	"go.opentelemetry.io/collector/pdata/pmetric"
	"go.opentelemetry.io/collector/pdata/pmetric/pmetricotlp"
	"go.opentelemetry.io/collector/pdata/ptrace"
	"go.opentelemetry.io/collector/pdata/ptrace/ptraceotlp"
	"google.golang.org/protobuf/proto"
)

// Case is one OTAP stream of one signal. Msgs holds ptrace.Traces,
// plog.Logs or pmetric.Metrics values, one per message.
type Case struct {
	Name   string
	Signal string // traces, logs or metrics
	Desc   string
	Opts   []cfg.Option // producer options; none means the producer defaults
	Loss   []string     // what the reference round trip changed or dropped
	Msgs   []any
}

type caseJSON struct {
	Signal       string   `json:"signal"`
	Description  string   `json:"description"`
	Messages     int      `json:"messages"`
	UpstreamLoss []string `json:"upstream_loss"`
}

func main() {
	if len(os.Args) > 1 && os.Args[1] == "-random" {
		randomMain(os.Args[2:])
		return
	}
	out := "../fixtures"
	if len(os.Args) > 1 {
		out = os.Args[1]
	}
	// Drop case directories from earlier runs; README.md stays.
	entries, _ := os.ReadDir(out)
	for _, e := range entries {
		if e.IsDir() {
			if err := os.RemoveAll(filepath.Join(out, e.Name())); err != nil {
				fmt.Fprintln(os.Stderr, err)
				os.Exit(1)
			}
		}
	}
	var cases []Case
	cases = append(cases, tracesCases()...)
	cases = append(cases, logsCases()...)
	cases = append(cases, metricsCases()...)
	cases = append(cases, minimalCases()...)
	sort.Slice(cases, func(i, j int) bool { return cases[i].Name < cases[j].Name })
	for _, c := range cases {
		if err := run(out, c); err != nil {
			fmt.Fprintf(os.Stderr, "%s: %v\n", c.Name, err)
			os.Exit(1)
		}
	}
}

// roundTrip feeds one message to the producer and the resulting batch to the
// consumer. It returns the batch, the marshalled input and the marshalled
// consumer output.
func roundTrip(signal string, m any, prod *arrowrecord.Producer, cons *arrowrecord.Consumer) (bar *colarspb.BatchArrowRecords, in, exp []byte, err error) {
	switch signal {
	case "traces":
		td := m.(ptrace.Traces)
		if in, err = ptraceotlp.NewExportRequestFromTraces(td).MarshalProto(); err != nil {
			return
		}
		if bar, err = prod.BatchArrowRecordsFromTraces(td); err != nil {
			return nil, nil, nil, fmt.Errorf("produce: %w", err)
		}
		got, cerr := cons.TracesFrom(bar)
		if cerr != nil {
			return nil, nil, nil, fmt.Errorf("consume: %w", cerr)
		}
		o := ptrace.NewTraces()
		if len(got) > 0 {
			o = got[0]
		}
		canonTraces(o)
		exp, err = ptraceotlp.NewExportRequestFromTraces(o).MarshalProto()
	case "logs":
		ld := m.(plog.Logs)
		if in, err = plogotlp.NewExportRequestFromLogs(ld).MarshalProto(); err != nil {
			return
		}
		if bar, err = prod.BatchArrowRecordsFromLogs(ld); err != nil {
			return nil, nil, nil, fmt.Errorf("produce: %w", err)
		}
		got, cerr := cons.LogsFrom(bar)
		if cerr != nil {
			return nil, nil, nil, fmt.Errorf("consume: %w", cerr)
		}
		o := plog.NewLogs()
		if len(got) > 0 {
			o = got[0]
		}
		canonLogs(o)
		exp, err = plogotlp.NewExportRequestFromLogs(o).MarshalProto()
	case "metrics":
		md := m.(pmetric.Metrics)
		if in, err = pmetricotlp.NewExportRequestFromMetrics(md).MarshalProto(); err != nil {
			return
		}
		if bar, err = prod.BatchArrowRecordsFromMetrics(md); err != nil {
			return nil, nil, nil, fmt.Errorf("produce: %w", err)
		}
		got, cerr := cons.MetricsFrom(bar)
		if cerr != nil {
			return nil, nil, nil, fmt.Errorf("consume: %w", cerr)
		}
		o := pmetric.NewMetrics()
		if len(got) > 0 {
			o = got[0]
		}
		canonMetrics(o)
		exp, err = pmetricotlp.NewExportRequestFromMetrics(o).MarshalProto()
	default:
		err = fmt.Errorf("unknown signal %q", signal)
	}
	return
}

func run(out string, c Case) error {
	dir := filepath.Join(out, c.Name)
	if err := os.RemoveAll(dir); err != nil {
		return err
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	obs := &observer{}
	prod := arrowrecord.NewProducerWithOptions(append(append([]cfg.Option{}, c.Opts...), cfg.WithObserver(obs))...)
	defer prod.Close()
	cons := arrowrecord.NewConsumer()
	defer cons.Close()

	var stream bytes.Buffer
	same := 0
	for n, m := range c.Msgs {
		bar, in, exp, err := roundTrip(c.Signal, m, prod, cons)
		if err != nil {
			return fmt.Errorf("message %d: %w", n, err)
		}
		for _, e := range obs.events {
			if !strings.HasPrefix(e, "new field") {
				fmt.Printf("  message %d: %s\n", n, e)
			}
		}
		obs.events = nil
		raw, err := proto.Marshal(bar)
		if err != nil {
			return err
		}
		stream.Write(binary.LittleEndian.AppendUint32(nil, uint32(len(raw))))
		stream.Write(raw)
		if bytes.Equal(in, exp) {
			same++
		}
		if err := os.WriteFile(filepath.Join(dir, fmt.Sprintf("input-%d.otlp", n)), in, 0o644); err != nil {
			return err
		}
		if err := os.WriteFile(filepath.Join(dir, fmt.Sprintf("expected-%d.otlp", n)), exp, 0o644); err != nil {
			return err
		}
	}
	if err := os.WriteFile(filepath.Join(dir, "stream.bin"), stream.Bytes(), 0o644); err != nil {
		return err
	}
	loss := c.Loss
	if loss == nil {
		loss = []string{}
	}
	js, err := json.MarshalIndent(caseJSON{c.Signal, c.Desc, len(c.Msgs), loss}, "", "  ")
	if err != nil {
		return err
	}
	if err := os.WriteFile(filepath.Join(dir, "case.json"), append(js, '\n'), 0o644); err != nil {
		return err
	}
	fmt.Printf("%-40s msgs=%d stream=%d bytes, expected==input byte-for-byte: %d/%d\n", c.Name, len(c.Msgs), stream.Len(), same, len(c.Msgs))
	return nil
}
