package main

import (
	"bufio"
	"context"
	"fmt"
	"os"
	"time"

	"go.opentelemetry.io/collector/pdata/plog/plogotlp"
	"go.opentelemetry.io/collector/pdata/pmetric/pmetricotlp"
	"go.opentelemetry.io/collector/pdata/ptrace/ptraceotlp"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/encoding/gzip"
	"google.golang.org/grpc/mem"
)

// A sink receives one framed request: 4-byte big-endian length followed by the
// serialized ExportTraceServiceRequest. The buffer is reused after return.
type sink interface {
	write(frame []byte, spans int) error
	close() error
}

// rawCodec lets us send the already-encoded request without re-marshalling.
type rawCodec struct{}

func (rawCodec) Name() string { return "proto" }
func (rawCodec) Marshal(v any) (mem.BufferSlice, error) {
	return mem.BufferSlice{mem.SliceBuffer(v.([]byte))}, nil
}
func (rawCodec) Unmarshal(data mem.BufferSlice, v any) error {
	*(v.(*[]byte)) = data.Materialize()
	return nil
}

type grpcSink struct {
	conn     *grpc.ClientConn
	rate     float64
	begin    time.Time
	sent     uint64
	accepted uint64
	logs     bool // send to LogsService; rejected records are counted, not fatal
	metrics  bool // send to MetricsService; rejected points are counted, not fatal
	rejected uint64
}

// bearer is a token that goes with every call. It is sent without TLS too:
// whether the connection is encrypted is the choice of --otlp-ca-file.
type bearer string

func (b bearer) GetRequestMetadata(context.Context, ...string) (map[string]string, error) {
	return map[string]string{"authorization": "Bearer " + string(b)}, nil
}
func (bearer) RequireTransportSecurity() bool { return false }

// accessOptions are the dial options of --otlp-token-env and --otlp-ca-file:
// the name of the environment variable that holds the token, and the only
// certificate authority to trust. An empty one adds nothing.
func accessOptions(tokenEnv, caFile string) ([]grpc.DialOption, error) {
	var opts []grpc.DialOption
	if tokenEnv != "" {
		token := os.Getenv(tokenEnv)
		if token == "" {
			return nil, fmt.Errorf("--otlp-token-env: the environment variable %s is not set or empty", tokenEnv)
		}
		opts = append(opts, grpc.WithPerRPCCredentials(bearer(token)))
	}
	if caFile != "" {
		creds, err := credentials.NewClientTLSFromFile(caFile, "")
		if err != nil {
			return nil, fmt.Errorf("--otlp-ca-file: %w", err)
		}
		opts = append(opts, grpc.WithTransportCredentials(creds))
	}
	return opts, nil
}

// newGRPCSink connects lazily. compression is "none" or "gzip". Without the
// options of accessOptions it uses neither TLS nor a token.
func newGRPCSink(endpoint string, rate float64, compression string, access ...grpc.DialOption) (*grpcSink, error) {
	calls := []grpc.CallOption{grpc.MaxCallSendMsgSize(64 << 20)}
	switch compression {
	case "none":
	case "gzip":
		calls = append(calls, grpc.UseCompressor(gzip.Name))
	default:
		return nil, fmt.Errorf("--compression must be none or gzip, not %q", compression)
	}
	// Of two transport credentials the later one counts.
	opts := append([]grpc.DialOption{grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithDefaultCallOptions(calls...)}, access...)
	conn, err := grpc.NewClient(endpoint, opts...)
	if err != nil {
		return nil, err
	}
	return &grpcSink{conn: conn, rate: rate, begin: time.Now()}, nil
}

func (s *grpcSink) write(frame []byte, spans int) error {
	if s.rate > 0 {
		due := s.begin.Add(time.Duration(float64(s.sent) / s.rate * float64(time.Second)))
		time.Sleep(time.Until(due))
	}
	method, decode := "/opentelemetry.proto.collector.trace.v1.TraceService/Export", s.decodeTraces
	if s.logs {
		method, decode = "/opentelemetry.proto.collector.logs.v1.LogsService/Export", s.decodeLogs
	}
	if s.metrics {
		method, decode = "/opentelemetry.proto.collector.metrics.v1.MetricsService/Export", s.decodeMetrics
	}
	var resp []byte
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	err := s.conn.Invoke(ctx, method, frame[4:], &resp, grpc.ForceCodecV2(rawCodec{}))
	if err != nil {
		return fmt.Errorf("otlp export: %w", err)
	}
	rejected, err := decode(resp)
	if err != nil {
		return err
	}
	s.sent += uint64(spans)
	s.accepted += uint64(spans) - rejected
	s.rejected += rejected
	return nil
}

func (s *grpcSink) decodeTraces(resp []byte) (uint64, error) {
	er := ptraceotlp.NewExportResponse()
	if err := er.UnmarshalProto(resp); err != nil {
		return 0, fmt.Errorf("decode export response: %w", err)
	}
	if n := er.PartialSuccess().RejectedSpans(); n > 0 {
		return 0, fmt.Errorf("server rejected %d spans: %s", n, er.PartialSuccess().ErrorMessage())
	}
	return 0, nil
}

func (s *grpcSink) decodeLogs(resp []byte) (uint64, error) {
	er := plogotlp.NewExportResponse()
	if err := er.UnmarshalProto(resp); err != nil {
		return 0, fmt.Errorf("decode export response: %w", err)
	}
	return uint64(er.PartialSuccess().RejectedLogRecords()), nil
}

func (s *grpcSink) decodeMetrics(resp []byte) (uint64, error) {
	er := pmetricotlp.NewExportResponse()
	if err := er.UnmarshalProto(resp); err != nil {
		return 0, fmt.Errorf("decode export response: %w", err)
	}
	return uint64(er.PartialSuccess().RejectedDataPoints()), nil
}

func (s *grpcSink) close() error { return s.conn.Close() }

// newBufFileSink wraps the file in a large write buffer.
func newBufFileSink(f *os.File) sink { return &bufFileSink{f: f, w: bufio.NewWriterSize(f, 4<<20)} }

type bufFileSink struct {
	f *os.File
	w *bufio.Writer
}

func (s *bufFileSink) write(frame []byte, _ int) error { _, err := s.w.Write(frame); return err }
func (s *bufFileSink) close() error {
	err := s.w.Flush()
	if cerr := s.f.Close(); err == nil {
		err = cerr
	}
	return err
}
