// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package server

import (
	"maps"
	"slices"
	"time"

	"google.golang.org/grpc"

	pb "github.com/Azure/dovetail/proto"
	"github.com/Azure/dovetail/proto/etcd/etcdserverpb"
)

// Only publish methods from services Dovetail implements, even if an older
// snapshot seeded the recorder with additional names. These names are unique
// across the public and internal service descriptors.
var rpcMethodNames = func() map[string]string {
	names := make(map[string]string)
	for _, service := range []*grpc.ServiceDesc{
		&etcdserverpb.KV_ServiceDesc, &etcdserverpb.Watch_ServiceDesc, &etcdserverpb.Lease_ServiceDesc,
		&etcdserverpb.Cluster_ServiceDesc, &etcdserverpb.Maintenance_ServiceDesc,
		&pb.FencedRevisionService_ServiceDesc, &pb.RestoreService_ServiceDesc,
	} {
		prefix := "/" + service.ServiceName + "/"
		for _, m := range service.Methods {
			names[prefix+m.MethodName] = m.MethodName
		}
		for _, m := range service.Streams {
			names[prefix+m.StreamName] = m.StreamName
		}
	}
	return names
}()

var rpcStatusNames = slices.Sorted(maps.Keys(grpcCodeByName))

func renderRPC(w *metricWriter, s RPCSnapshot) {
	// The recorder supplies methods in stable order. Histogram is a window of
	// recent observations, not cumulative Prometheus histogram buckets.
	family := func(name, help, kind string, emit func(string, MethodSnapshot)) {
		w.family(name, help, kind)
		for _, m := range s.Methods {
			if method, ok := rpcMethodNames[m.Method]; ok {
				emit(method, m)
			}
		}
	}
	family("rpc_requests_total", "Completed RPCs including errors.", "counter", func(method string, m MethodSnapshot) {
		w.sample(float64(m.Count), "method", method)
	})
	family("rpc_errors_total", "Failed RPCs.", "counter", func(method string, m MethodSnapshot) {
		w.sample(float64(m.ErrorCount), "method", method)
	})
	family("rpc_errors_by_code_total", "Failed RPCs by gRPC status.", "counter", func(method string, m MethodSnapshot) {
		for _, code := range rpcStatusNames {
			if count, ok := m.ErrorsByCode[code]; ok {
				w.sample(float64(count), "method", method, "code", code)
			}
		}
	})
	family("rpc_duration_seconds", "Sampled RPC latency quantiles in the latest collection window.", "gauge", func(method string, m MethodSnapshot) {
		if len(m.Histogram) > 0 {
			w.sample(m.P50Ms/1000, "method", method, "quantile", "0.5")
			w.sample(m.P95Ms/1000, "method", method, "quantile", "0.95")
			w.sample(m.P99Ms/1000, "method", method, "quantile", "0.99")
		}
	})
	family("rpc_duration_avg_seconds", "Mean sampled RPC latency in the latest collection window.", "gauge", func(method string, m MethodSnapshot) {
		if len(m.Histogram) > 0 {
			w.sample(m.AvgMs/1000, "method", method)
		}
	})
}

func renderCommandQueue(w *metricWriter, s CommandQueueSnapshot) {
	w.counter("cmdq_batches_total", "Write batches executed.", float64(s.BatchesExecuted))
	w.counter("cmdq_commands_total", "Commands processed by write executors.", float64(s.CommandsProcessed))
	w.counter("cmdq_key_overlap_waits_total", "Waits for overlapping keys.", float64(s.KeyOverlapWaits))
	w.counter("cmdq_semaphore_waits_total", "Waits for a batch slot.", float64(s.SemaphoreWaits))
	w.counter("cmdq_semaphore_wait_seconds_total", "Time waiting for batch slots.", time.Duration(s.TotalSemWaitNs).Seconds())
	w.counter("cmdq_execution_seconds_total", "Time spent executing write batches.", time.Duration(s.TotalExecTimeNs).Seconds())
}

func renderPools(w *metricWriter, s PoolSnapshot) {
	pools := [...]struct {
		name  string
		stats *PoolStatEntry
	}{{"write", &s.Write}, {"read", &s.Read}, {"watch", s.Watch}, {"lease", s.Lease}}
	w.family("pool_connections", "PostgreSQL connections by pool and state.", "gauge")
	for _, p := range pools {
		if p.stats != nil {
			w.sample(float64(p.stats.AcquiredConns), "pool", p.name, "state", "acquired")
			w.sample(float64(p.stats.IdleConns), "pool", p.name, "state", "idle")
		}
	}
	for _, m := range []struct {
		name, help, kind string
		get              func(*PoolStatEntry) float64
	}{
		{"pool_total_connections", "All connections in the pool including those being constructed.", "gauge", func(p *PoolStatEntry) float64 { return float64(p.TotalConns) }},
		{"pool_max_connections", "Configured connection limit.", "gauge", func(p *PoolStatEntry) float64 { return float64(p.MaxConns) }},
		{"pool_min_connections", "Configured minimum connections.", "gauge", func(p *PoolStatEntry) float64 { return float64(p.MinConns) }},
		{"pool_acquires_total", "Successful connection acquisitions.", "counter", func(p *PoolStatEntry) float64 { return float64(p.AcquireCount) }},
		{"pool_acquire_seconds_total", "Time spent acquiring connections.", "counter", func(p *PoolStatEntry) float64 { return p.AcquireDuration.Seconds() }},
		{"pool_empty_acquires_total", "Acquisitions that waited for a connection.", "counter", func(p *PoolStatEntry) float64 { return float64(p.EmptyAcquireCount) }},
		{"pool_canceled_acquires_total", "Acquisitions canceled before completion.", "counter", func(p *PoolStatEntry) float64 { return float64(p.CanceledAcquireCount) }},
	} {
		w.family(m.name, m.help, m.kind)
		for _, p := range pools {
			if p.stats != nil {
				w.sample(m.get(p.stats), "pool", p.name)
			}
		}
	}
}

func renderWatch(w *metricWriter, s WatchSnapshot) {
	w.gauge("watch_active_watchers", "Registered logical subscriptions.", float64(s.ActiveWatchers))
	w.gauge("watch_active_streams", "Open Watch RPCs.", float64(s.ActiveStreams))
	w.gauge("watch_watchers_per_stream", "Mean logical subscriptions per open Watch RPC.", s.WatchersPerStream)
	w.gauge("watch_blocked_watchers", "Subscriptions currently blocked on delivery.", float64(s.BlockedWatchers))
	w.gauge("watch_events_delivered", "Events sent for currently registered subscriptions.", float64(s.EventsDelivered))
	w.gauge("watch_delivery_errors", "Delivery errors for currently registered subscriptions.", float64(s.DeliveryErrors))
	w.gauge("watch_events_dropped", "Events filtered for currently registered subscriptions.", float64(s.EventsDropped))
	w.counter("watch_channel_full_episodes_total", "Transitions into blocked watch delivery.", float64(s.ChannelFullEpisodes))
	w.counter("watch_channel_recovered_total", "Blocked episodes cleared by draining.", float64(s.ChannelRecovered))
	w.counter("watch_delivery_stalls_total", "Subscriptions terminated by live delivery stalls.", float64(s.DeliveryStalls))
	w.counter("watch_replay_errors_total", "Non-timeout replay failures.", float64(s.ReplayErrors))
	w.counter("watch_replay_delivery_timeouts_total", "Replay delivery timeouts.", float64(s.ReplayDeliveryTimeouts))
	w.family("watch_stream_failures_total", "Watch RPC failures by terminal delivery cause.", "counter")
	w.sample(float64(s.StreamFailureDeliveryStall), "reason", "delivery_stall")
	w.sample(float64(s.StreamFailureSendTimeout), "reason", "send_timeout")
	w.sample(float64(s.StreamFailureSendError), "reason", "send_error")
}

func renderGRPC(w *metricWriter, s GRPCConnSnapshot) {
	w.gauge("grpc_active_connections", "Active public gRPC connections.", float64(s.ActiveConns))
	w.counter("grpc_connections_accepted_total", "Public gRPC connections accepted.", float64(s.TotalAccepts))
	w.counter("grpc_connections_closed_total", "Public gRPC connections closed.", float64(s.TotalCloses))
	w.gauge("grpc_watch_streams", "Active Watch RPCs at connection sampling time.", float64(s.WatchStreams))
}

func renderProcess(w *metricWriter, s ProcessSnapshot) {
	w.gauge("process_goroutines", "Current Go goroutines.", float64(s.Goroutines))
	w.gauge("process_cpus", "Logical CPUs visible to the Go runtime.", float64(s.NumCPU))
	w.gauge("process_heap_alloc_bytes", "Allocated Go heap bytes.", float64(s.HeapAllocB))
	w.gauge("process_heap_in_use_bytes", "Bytes in in-use Go heap spans.", float64(s.HeapInUseB))
	w.gauge("process_heap_sys_bytes", "Go heap bytes obtained from the OS.", float64(s.HeapSysB))
	w.counter("process_gc_cycles_total", "Completed garbage collections.", float64(s.NumGC))
	if s.NumGC != 0 {
		w.gauge("process_gc_last_pause_seconds", "Most recent garbage collection pause.", float64(s.GCPauseNs)/float64(time.Second))
	}
	w.gauge("process_gc_cpu_ratio", "Fraction of available CPU time spent in garbage collection.", s.GCCPUFrac)
	if s.rssAvailable {
		w.gauge("process_resident_memory_bytes", "Resident process memory.", float64(s.RSSB))
	}
	if s.cpuAvailable {
		w.gauge("process_cpu_cores", "Process CPU usage in cores.", s.CPUPercent/100)
	}
	if s.diskAvailable {
		w.counter("process_disk_read_bytes_total", "Bytes read from disk by the process.", float64(s.DiskReadBytes))
		w.counter("process_disk_written_bytes_total", "Bytes written to disk by the process.", float64(s.DiskWriteBytes))
	}
	if s.networkAvailable {
		w.counter("host_network_transmit_bytes_total", "Bytes sent across host interfaces.", float64(s.NetSentBytes))
		w.counter("host_network_receive_bytes_total", "Bytes received across host interfaces.", float64(s.NetRecvBytes))
	}
}
