package main

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"
	"sync"
	"syscall"
	"time"

	"go.opentelemetry.io/collector/pdata/plog/plogotlp"
	"go.opentelemetry.io/collector/pdata/pmetric/pmetricotlp"
	"go.opentelemetry.io/collector/pdata/ptrace/ptraceotlp"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	ggzip "google.golang.org/grpc/encoding/gzip"
	"google.golang.org/grpc/mem"
	"google.golang.org/grpc/metadata"
)

// rawCodec sends the request bytes of the file as they are.
type rawCodec struct{}

func (rawCodec) Name() string { return "proto" }
func (rawCodec) Marshal(v any) (mem.BufferSlice, error) {
	return mem.BufferSlice{mem.SliceBuffer(v.([]byte))}, nil
}
func (rawCodec) Unmarshal(data mem.BufferSlice, v any) error {
	*(v.(*[]byte)) = data.Materialize()
	return nil
}

type headers []string // "name: value"

func (h *headers) String() string     { return strings.Join(*h, ",") }
func (h *headers) Set(s string) error { *h = append(*h, s); return nil }

// rejected decodes an export response of the signal and returns the number of
// refused items and the store's message.
func rejected(signal string, body []byte) (int64, string, error) {
	switch signal {
	case "traces":
		r := ptraceotlp.NewExportResponse()
		err := r.UnmarshalProto(body)
		return r.PartialSuccess().RejectedSpans(), r.PartialSuccess().ErrorMessage(), err
	case "logs":
		r := plogotlp.NewExportResponse()
		err := r.UnmarshalProto(body)
		return r.PartialSuccess().RejectedLogRecords(), r.PartialSuccess().ErrorMessage(), err
	case "metrics":
		r := pmetricotlp.NewExportResponse()
		err := r.UnmarshalProto(body)
		return r.PartialSuccess().RejectedDataPoints(), r.PartialSuccess().ErrorMessage(), err
	}
	return 0, "", fmt.Errorf("unknown signal %q", signal)
}

var grpcMethod = map[string]string{
	"traces":  "/opentelemetry.proto.collector.trace.v1.TraceService/Export",
	"logs":    "/opentelemetry.proto.collector.logs.v1.LogsService/Export",
	"metrics": "/opentelemetry.proto.collector.metrics.v1.MetricsService/Export",
}

func replay(args []string) error {
	fs := flag.NewFlagSet("replay", flag.ExitOnError)
	file := fs.String("file", "", "length-prefixed request file")
	signal := fs.String("signal", "", "traces, logs or metrics")
	grpcAddr := fs.String("grpc", "", "HOST:PORT for OTLP gRPC")
	httpURL := fs.String("http", "", "full URL for OTLP HTTP/protobuf (when the store has no gRPC)")
	inflight := fs.Int("inflight", 1, "requests in flight")
	var hdr headers
	fs.Var(&hdr, "H", `request header "name: value" (repeatable)`)
	fs.Parse(args)
	if _, ok := grpcMethod[*signal]; !ok || *file == "" || (*grpcAddr == "") == (*httpURL == "") || *inflight < 1 {
		return fmt.Errorf("need -file, -signal and exactly one of -grpc, -http")
	}
	var send func([]byte) ([]byte, error)
	if *grpcAddr != "" {
		conn, err := grpc.NewClient(*grpcAddr, grpc.WithTransportCredentials(insecure.NewCredentials()),
			grpc.WithDefaultCallOptions(grpc.MaxCallSendMsgSize(64<<20), grpc.UseCompressor(ggzip.Name)))
		if err != nil {
			return err
		}
		defer conn.Close()
		md := metadata.MD{}
		for _, h := range hdr {
			k, v, _ := strings.Cut(h, ":")
			md.Append(k, strings.TrimSpace(v))
		}
		send = func(b []byte) ([]byte, error) {
			ctx, cancel := context.WithTimeout(metadata.NewOutgoingContext(context.Background(), md), 5*time.Minute)
			defer cancel()
			var resp []byte
			err := conn.Invoke(ctx, grpcMethod[*signal], b, &resp, grpc.ForceCodecV2(rawCodec{}))
			return resp, err
		}
	} else {
		client := &http.Client{Timeout: 5 * time.Minute, Transport: plainReplies()}
		send = func(b []byte) ([]byte, error) {
			var z bytes.Buffer
			w := gzip.NewWriter(&z)
			w.Write(b)
			w.Close()
			req, err := http.NewRequest("POST", *httpURL, &z)
			if err != nil {
				return nil, err
			}
			req.Header.Set("Content-Type", "application/x-protobuf")
			req.Header.Set("Content-Encoding", "gzip")
			for _, h := range hdr {
				k, v, _ := strings.Cut(h, ":")
				req.Header.Set(k, strings.TrimSpace(v))
			}
			resp, err := client.Do(req)
			if err != nil {
				return nil, err
			}
			defer resp.Body.Close()
			body, err := io.ReadAll(resp.Body)
			if err == nil && resp.StatusCode/100 != 2 {
				err = fmt.Errorf("status %d: %.300s", resp.StatusCode, body)
			}
			return body, err
		}
	}

	res := struct {
		Transport     string  `json:"transport"`
		Signal        string  `json:"signal"`
		Inflight      int     `json:"inflight"`
		Requests      int     `json:"requests"`
		Bytes         int64   `json:"bytes_uncompressed"`
		MaxBytes      int     `json:"max_request_bytes"`
		Seconds       float64 `json:"seconds"`
		ClientCPU     float64 `json:"client_cpu_seconds"` // reading, compressing and sending
		Failed        int     `json:"failed_requests"`
		Partial       int     `json:"partially_refused_requests"`
		RejectedItems int64   `json:"refused_items"`
		FirstError    string  `json:"first_error,omitempty"`
		Messages      int     `json:"accepted_with_a_message"` // nothing refused, but the store had a remark
		FirstMessage  string  `json:"first_message,omitempty"`
	}{Transport: "grpc", Signal: *signal, Inflight: *inflight}
	if *httpURL != "" {
		res.Transport = "http"
	}
	var mu sync.Mutex
	var wg sync.WaitGroup
	slots := make(chan struct{}, *inflight)
	stop := fmt.Errorf("stop")
	start := time.Now()
	err := frames(*file, func(b []byte) error {
		slots <- struct{}{}
		mu.Lock()
		failed := res.Failed > 0
		res.Requests++
		res.Bytes += int64(len(b))
		res.MaxBytes = max(res.MaxBytes, len(b))
		mu.Unlock()
		if failed {
			return stop
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			defer func() { <-slots }()
			body, err := send(b)
			var n int64
			var msg string
			if err == nil {
				n, msg, err = rejected(*signal, body)
			}
			mu.Lock()
			defer mu.Unlock()
			if err != nil {
				res.Failed++
				msg = err.Error()
			} else if n > 0 {
				res.Partial++
				res.RejectedItems += n
			} else {
				if msg != "" {
					if res.Messages++; res.Messages == 1 {
						res.FirstMessage = msg
					}
				}
				return
			}
			if res.FirstError == "" {
				res.FirstError = msg
			}
		}()
		return nil
	})
	wg.Wait()
	res.Seconds = time.Since(start).Seconds()
	var use syscall.Rusage
	if syscall.Getrusage(syscall.RUSAGE_SELF, &use) == nil {
		res.ClientCPU = float64(use.Utime.Nano()+use.Stime.Nano()) / 1e9
	}
	json.NewEncoder(os.Stdout).Encode(res)
	if err != nil && err != stop {
		return err
	}
	if res.Failed > 0 || res.Partial > 0 || res.Requests == 0 {
		return fmt.Errorf("%d requests failed, %d partially refused of %d: %s", res.Failed, res.Partial, res.Requests, res.FirstError)
	}
	return nil
}

// plainReplies is a transport that does not offer to take compressed replies:
// with Go's default one store would compress and the others would not.
func plainReplies() *http.Transport {
	t := http.DefaultTransport.(*http.Transport).Clone()
	t.DisableCompression = true
	return t
}

// sink accepts OTLP over gRPC and over HTTP on one port, throws every request
// away and answers at once that everything was accepted. A replay into it takes
// the time that the client alone needs.
func sink(args []string) error {
	fs := flag.NewFlagSet("sink", flag.ExitOnError)
	listen := fs.String("listen", ":4317", "address")
	fs.Parse(args)
	srv := &http.Server{Addr: *listen, Protocols: new(http.Protocols), Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		io.Copy(io.Discard, r.Body)
		if strings.HasPrefix(r.Header.Get("Content-Type"), "application/grpc") {
			w.Header().Set("Content-Type", "application/grpc")
			w.Header().Set("Trailer", "Grpc-Status")
			w.Write(make([]byte, 5)) // an empty message, which is a full success
			w.Header().Set("Grpc-Status", "0")
		}
	})}
	srv.Protocols.SetHTTP1(true)
	srv.Protocols.SetUnencryptedHTTP2(true)
	return srv.ListenAndServe()
}
