// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package main

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"hash"
	"io"
	"os"
	"slices"
	"strings"
	"sync"
	"time"

	pb "go.etcd.io/etcd/api/v3/etcdserverpb"
	clientv3 "go.etcd.io/etcd/client/v3"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/stats"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

type rangeCompareConfig struct {
	mode, profile   string
	limit, revision int64
	maxRecv         int
	timeout         time.Duration
}

func (rc rangeCompareConfig) validate(mc MicroConfig, endpoints []string) error {
	switch rc.mode {
	case "unary", "paginated", "stream", "stream-merge":
	default:
		return fmt.Errorf("unknown --micro-range-mode %q", rc.mode)
	}
	switch rc.profile {
	case "full", "keys-only", "count-only":
	default:
		return fmt.Errorf("unknown --micro-range-profile %q", rc.profile)
	}
	switch {
	case rc.limit < 0:
		return errors.New("--micro-range-limit must be nonnegative")
	case rc.profile == "count-only" && rc.limit > 0:
		return errors.New("--micro-range-limit is not applicable to count-only")
	case rc.revision < 0:
		return errors.New("--micro-range-revision must be nonnegative")
	case rc.revision > 0 && !mc.SkipSeed:
		return errors.New("--micro-range-revision requires --micro-skip-seed")
	case mc.SeedOnly && mc.SkipSeed:
		return errors.New("--micro-seed-only and --micro-skip-seed are mutually exclusive")
	case rc.maxRecv <= 0:
		return errors.New("--micro-range-max-recv-bytes must be positive")
	case rc.timeout <= 0:
		return errors.New("--micro-range-timeout must be positive")
	case mc.Prefix == "":
		return errors.New("--micro-prefix must not be empty")
	case mc.ValueSize <= 0:
		return errors.New("--micro-value-size must be positive")
	case mc.Keys <= 0 || mc.Keys > 100_000_000:
		return errors.New("--micro-keys must be between 1 and 100 million")
	case mc.PageLimit <= 0:
		return errors.New("--micro-page-limit must be positive")
	case mc.Iterations <= 0:
		return errors.New("--micro-iterations must be positive")
	case mc.Warmup < 0:
		return errors.New("--micro-warmup must be nonnegative")
	case len(endpoints) != 1 || strings.TrimSpace(endpoints[0]) == "":
		return errors.New("rangecompare requires one endpoint")
	}
	return nil
}

type rangeCompareSample struct {
	keys, rpcs, messages, maxMessageBytes int
	totalCount                            int64
	logicalBytes, protobufBytes           int64
	digest                                [sha256.Size]byte
	firstUsable, completion               time.Duration
}

type rangeCompareSampleKey struct{}

// Read the decoded message sizes from gRPC rather than walking every KV again
// with proto.Size. InPayload is called synchronously on the Range/Recv path.
type rangeComparePayloadStats struct{}

func (rangeComparePayloadStats) TagRPC(ctx context.Context, _ *stats.RPCTagInfo) context.Context {
	return ctx
}
func (rangeComparePayloadStats) HandleRPC(ctx context.Context, event stats.RPCStats) {
	p, ok := event.(*stats.InPayload)
	if !ok {
		return
	}
	if r, ok := ctx.Value(rangeCompareSampleKey{}).(*rangeCompareSample); ok {
		r.messages++
		r.protobufBytes += int64(p.Length)
		r.maxMessageBytes = max(r.maxMessageBytes, p.Length)
	}
}
func (rangeComparePayloadStats) TagConn(ctx context.Context, _ *stats.ConnTagInfo) context.Context {
	return ctx
}
func (rangeComparePayloadStats) HandleConn(context.Context, stats.ConnStats) {}

type rangeCompareDigest struct {
	hash.Hash
	lengths [16]byte
}

func (h *rangeCompareDigest) add(key, value []byte) {
	binary.BigEndian.PutUint64(h.lengths[:8], uint64(len(key)))
	binary.BigEndian.PutUint64(h.lengths[8:], uint64(len(value)))
	_, _ = h.Write(h.lengths[:])
	_, _ = h.Write(key)
	_, _ = h.Write(value)
}

func (rc rangeCompareConfig) expectedKeys(mc MicroConfig) int {
	if rc.profile == "count-only" {
		return 0
	}
	if rc.limit > 0 {
		return int(min(rc.limit, int64(mc.Keys)))
	}
	return mc.Keys
}

func (rc rangeCompareConfig) expectedDigest(mc MicroConfig) (digest [sha256.Size]byte) {
	if rc.profile == "count-only" {
		return digest
	}
	h := rangeCompareDigest{Hash: sha256.New()}
	var value []byte
	if rc.profile != "keys-only" {
		value = makeValue(mc.ValueSize, "prng") // same dataset as seedKeys
	}
	for i := range rc.expectedKeys(mc) {
		h.add([]byte(microKey(mc.Prefix, i)), value)
	}
	h.Sum(digest[:0])
	return digest
}

var errRangeCompareResult = errors.New("invalid range result")

func (rc rangeCompareConfig) once(ctx context.Context, cli pb.KVClient, mc MicroConfig) (rangeCompareSample, error) {
	var r rangeCompareSample
	start := time.Now()
	ctx = context.WithValue(ctx, rangeCompareSampleKey{}, &r)
	req := &pb.RangeRequest{
		Key: []byte(mc.Prefix), RangeEnd: []byte(clientv3.GetPrefixRangeEnd(mc.Prefix)),
		Limit: rc.limit, Revision: rc.revision, KeysOnly: rc.profile == "keys-only", CountOnly: rc.profile == "count-only",
	}
	recv := grpc.MaxCallRecvMsgSize(rc.maxRecv)
	var h rangeCompareDigest
	if !req.CountOnly {
		h.Hash = sha256.New()
	}
	consume := func(resp *pb.RangeResponse) {
		if r.firstUsable == 0 && (len(resp.Kvs) > 0 || (req.CountOnly && resp.Header != nil)) {
			r.firstUsable = time.Since(start)
		}
		r.keys += len(resp.Kvs)
		if req.CountOnly {
			return
		}
		for _, kv := range resp.Kvs {
			r.logicalBytes += int64(len(kv.GetKey()) + len(kv.GetValue()))
			h.add(kv.GetKey(), kv.GetValue())
		}
	}
	var header *pb.ResponseHeader
	var more bool
	switch rc.mode {
	case "unary", "paginated":
		paginate := rc.mode == "paginated" && !req.CountOnly
		for {
			if paginate {
				req.Limit = int64(mc.PageLimit)
				if rc.limit > 0 {
					req.Limit = min(req.Limit, rc.limit-int64(r.keys))
				}
			}
			r.rpcs++
			resp, err := cli.Range(ctx, req, recv)
			if err != nil {
				return r, err
			}
			if r.rpcs == 1 {
				header, r.totalCount = resp.Header, resp.Count
			} else if resp.Count != r.totalCount-int64(r.keys) {
				return r, fmt.Errorf("%w: page count %d, expected remaining %d", errRangeCompareResult, resp.Count, r.totalCount-int64(r.keys))
			}
			if req.Limit > 0 && int64(len(resp.Kvs)) > req.Limit {
				return r, fmt.Errorf("%w: page exceeded request limit", errRangeCompareResult)
			}
			consume(resp)
			more = resp.More
			if !more || !paginate || (rc.limit > 0 && int64(r.keys) == rc.limit) {
				break
			}
			if len(resp.Kvs) == 0 || header.GetRevision() <= 0 {
				return r, fmt.Errorf("%w: cannot continue Range", errRangeCompareResult)
			}
			if req.Revision == 0 {
				req.Revision = header.Revision
			}
			next := nextKey(resp.Kvs[len(resp.Kvs)-1].GetKey())
			if next <= string(req.Key) || (string(req.RangeEnd) != "\x00" && next >= string(req.RangeEnd)) {
				return r, fmt.Errorf("%w: invalid Range continuation key", errRangeCompareResult)
			}
			req.Key = []byte(next)
		}
	case "stream", "stream-merge":
		// Cancel explicitly if we reject a malformed chunk before reaching EOF.
		ctx, cancel := context.WithCancel(ctx)
		defer cancel()
		r.rpcs++
		stream, err := cli.RangeStream(ctx, req, recv)
		if err != nil {
			return r, err
		}
		var merged pb.RangeResponse
		for {
			message, err := stream.Recv()
			if errors.Is(err, io.EOF) {
				break
			}
			if err != nil {
				return r, err
			}
			chunk := message.GetRangeResponse()
			if chunk == nil || header != nil {
				return r, fmt.Errorf("%w: missing chunk or extra chunk after final header", errRangeCompareResult)
			}
			header, r.totalCount, more = chunk.Header, chunk.Count, chunk.More
			if rc.mode == "stream-merge" {
				proto.Merge(&merged, chunk)
			} else {
				consume(chunk)
			}
		}
		if rc.mode == "stream-merge" {
			header, r.totalCount, more = merged.Header, merged.Count, merged.More
			consume(&merged)
		}
	default:
		return r, fmt.Errorf("unknown Range comparison mode %q", rc.mode)
	}
	expected := r.totalCount
	if req.CountOnly {
		expected = 0
	} else if rc.limit > 0 {
		expected = min(expected, rc.limit)
	}
	if header.GetRevision() <= 0 || r.totalCount < 0 || expected != int64(r.keys) || more != (!req.CountOnly && expected < r.totalCount) {
		return r, fmt.Errorf("%w: header revision %d, count %d, decoded %d (expected %d), more %t", errRangeCompareResult, header.GetRevision(), r.totalCount, r.keys, expected, more)
	}
	if !req.CountOnly {
		h.Sum(r.digest[:0])
	}
	r.completion = time.Since(start)
	return r, nil
}

type rangeCompareResult struct {
	Label              string              `json:"label,omitempty"`
	Mode               string              `json:"mode"`
	Profile            string              `json:"profile"`
	Prefix             string              `json:"prefix"`
	DatasetKeys        int                 `json:"dataset_keys"`
	KeysPerList        int                 `json:"keys_per_list"`
	ValueBytes         int                 `json:"value_bytes"`
	PageLimit          int                 `json:"page_limit"`
	Limit              int64               `json:"limit"`
	Revision           int64               `json:"revision"`
	MaxRecvBytes       int                 `json:"max_recv_bytes"`
	ListTimeout        string              `json:"list_timeout"`
	StartedAt          time.Time           `json:"started_at"`
	FinishedAt         time.Time           `json:"finished_at"`
	VerifiedSHA256     string              `json:"verified_key_value_sha256,omitempty"`
	RPCs               int                 `json:"rpcs"`
	ResponseMessages   int                 `json:"response_messages"`
	ResponseProtoBytes int64               `json:"response_proto_bytes"`
	MaxMessageBytes    int                 `json:"max_message_proto_bytes"`
	VerifiedKeys       int64               `json:"verified_keys"`
	VerifiedTotalCount int64               `json:"verified_total_count"`
	VerifiedBytes      int64               `json:"verified_logical_bytes"`
	Statuses           map[string]int      `json:"status_counts"`
	ExampleErrors      map[string]string   `json:"example_errors,omitempty"`
	FirstUsable        rangeCompareLatency `json:"first_usable"`
	Completion         rangeCompareLatency `json:"completion"`
}

type rangeCompareLatency struct {
	MicroResult
	P95Ms float64 `json:"p95_ms"`
}

func (rc rangeCompareConfig) run(ctx context.Context, cfg Config, mc MicroConfig, numClients int) error {
	if !mc.SkipSeed {
		clients, err := createClients(cfg, numClients)
		if err != nil {
			return err
		}
		fmt.Printf("micro/rangecompare: seeding %d keys under %s\n", mc.Keys, mc.Prefix)
		err = seedKeys(ctx, clients, mc.Prefix, mc.Keys, mc.ValueSize)
		for _, c := range clients {
			c.Close()
		}
		if err != nil {
			return err
		}
	}
	if mc.SeedOnly || ctx.Err() != nil {
		return ctx.Err()
	}
	tlsCfg, err := buildTLSConfig(cfg.TLS)
	if err != nil {
		return err
	}
	creds := insecure.NewCredentials()
	if tlsCfg != nil {
		creds = credentials.NewTLS(tlsCfg)
	}
	endpoint := strings.TrimPrefix(strings.TrimPrefix(cfg.Endpoints[0], "http://"), "https://")
	if strings.HasPrefix(cfg.Endpoints[0], "https://") && tlsCfg == nil {
		return errors.New("rangecompare: https endpoint requires TLS flags (e.g. --cacert)")
	}
	conn, err := grpc.NewClient("passthrough:///"+endpoint, grpc.WithTransportCredentials(creds), grpc.WithDisableRetry(),
		grpc.WithStatsHandler(rangeComparePayloadStats{}))
	if err != nil {
		return fmt.Errorf("failed to create Range comparison connection: %w", err)
	}
	defer conn.Close()
	cli := pb.NewKVClient(conn)
	wantDigest := rc.expectedDigest(mc)
	if !mc.StartAt.IsZero() {
		if err := waitUntil(ctx, mc.StartAt); err != nil {
			return err
		}
	}
	var results []rangeCompareResult
	for _, c := range mc.Concurrency {
		result := rc.measure(ctx, cli, mc, c, wantDigest)
		results = append(results, result)
		if ctx.Err() != nil {
			break
		}
	}
	data, err := json.MarshalIndent(results, "", "  ")
	if err != nil {
		return fmt.Errorf("failed to marshal Range comparison results: %w", err)
	}
	fmt.Println(string(data))
	if mc.JSONOut != "" {
		if err := os.WriteFile(mc.JSONOut, data, 0o644); err != nil {
			return fmt.Errorf("failed to write Range comparison results: %w", err)
		}
	}
	return ctx.Err()
}

func (rc rangeCompareConfig) measure(ctx context.Context, cli pb.KVClient, mc MicroConfig, c int, wantDigest [sha256.Size]byte) rangeCompareResult {
	c = min(c, mc.Iterations)
	once := func(ctx context.Context) (rangeCompareSample, error) {
		ctx, cancel := context.WithTimeout(ctx, rc.timeout)
		defer cancel()
		return rc.once(ctx, cli, mc)
	}
	var wg sync.WaitGroup
	if mc.Warmup > 0 {
		warmCtx, stop := context.WithTimeout(ctx, mc.Warmup)
		for range c {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for warmCtx.Err() == nil {
					if _, err := once(warmCtx); err != nil {
						return // surface the failure during the measured phase
					}
				}
			}()
		}
		wg.Wait()
		stop()
	}
	wantKeys := rc.expectedKeys(mc)
	result := rangeCompareResult{
		Label: mc.Label, Mode: rc.mode, Profile: rc.profile, Prefix: mc.Prefix, DatasetKeys: mc.Keys,
		KeysPerList: wantKeys, ValueBytes: mc.ValueSize, Limit: rc.limit, Revision: rc.revision,
		PageLimit: mc.PageLimit, MaxRecvBytes: rc.maxRecv, ListTimeout: rc.timeout.String(),
		Statuses: make(map[string]int), ExampleErrors: make(map[string]string),
	}
	first, full := &latencies{}, &latencies{}
	var mu sync.Mutex
	start := make(chan struct{})
	for worker := range c {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			for i := worker; i < mc.Iterations && ctx.Err() == nil; i += c {
				s, err := once(ctx)
				if err == nil && (s.keys != wantKeys || s.totalCount != int64(mc.Keys) || s.digest != wantDigest) {
					err = fmt.Errorf("%w: got %d keys, total %d, digest %x; expected %d keys, total %d, digest %x",
						errRangeCompareResult, s.keys, s.totalCount, s.digest, wantKeys, mc.Keys, wantDigest)
				}
				if err == nil {
					first.add(s.firstUsable)
					full.add(s.completion)
				} else {
					first.errs.Add(1)
					full.errs.Add(1)
				}
				mu.Lock()
				code := status.Code(err).String()
				if errors.Is(err, errRangeCompareResult) {
					code = "InvalidResult"
				}
				result.Statuses[code]++
				if err != nil {
					if _, ok := result.ExampleErrors[code]; !ok {
						result.ExampleErrors[code] = err.Error()
					}
				} else {
					result.VerifiedKeys += int64(s.keys)
					result.VerifiedTotalCount += s.totalCount
					result.VerifiedBytes += s.logicalBytes
				}
				result.RPCs += s.rpcs
				result.ResponseMessages += s.messages
				result.ResponseProtoBytes += s.protobufBytes
				result.MaxMessageBytes = max(result.MaxMessageBytes, s.maxMessageBytes)
				mu.Unlock()
			}
		}()
	}
	result.StartedAt = time.Now()
	close(start)
	wg.Wait()
	result.FinishedAt = time.Now()
	if result.Statuses["OK"] > 0 && rc.profile != "count-only" {
		result.VerifiedSHA256 = hex.EncodeToString(wantDigest[:])
	}
	for _, metric := range []struct {
		name string
		lat  *latencies
		out  *rangeCompareLatency
	}{{"first_usable", first, &result.FirstUsable}, {"completion", full, &result.Completion}} {
		metric.out.MicroResult = metric.lat.result("rangecompare", metric.name, c, result.FinishedAt.Sub(result.StartedAt))
		slices.Sort(metric.lat.samples) // workers drained; use the same percentile rule as MicroResult
		metric.out.P95Ms = float64(percentile(metric.lat.samples, 95)) / float64(time.Millisecond)
		if !mc.Histogram {
			metric.out.Histogram = nil
		}
	}
	return result
}
