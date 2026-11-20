// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package etcdserverpb

import (
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
)

func TestRangeStreamWireContract(t *testing.T) {
	t.Parallel()

	method := File_etcdserverpb_rpc_proto.Services().ByName("KV").Methods().ByName("RangeStream")
	require.NotNil(t, method)
	require.False(t, method.IsStreamingClient())
	require.True(t, method.IsStreamingServer())
	require.Equal(t, protoreflect.FullName("etcdserverpb.RangeRequest"), method.Input().FullName())
	require.Equal(t, protoreflect.FullName("etcdserverpb.RangeStreamResponse"), method.Output().FullName())
	field := method.Output().Fields().ByNumber(1)
	require.NotNil(t, field)
	require.Equal(t, protoreflect.Name("range_response"), field.Name())
	require.Equal(t, protoreflect.Optional, field.Cardinality())
	require.Equal(t, protoreflect.FullName("etcdserverpb.RangeResponse"), field.Message().FullName())

	streams := KV_ServiceDesc.Streams
	require.Equal(t, "/etcdserverpb.KV/RangeStream", KV_RangeStream_FullMethodName)
	require.Len(t, streams, 1)
	require.Equal(t, "RangeStream", streams[0].StreamName)
	require.True(t, streams[0].ServerStreams)
	require.False(t, streams[0].ClientStreams)

	response := &RangeResponse{Header: &ResponseHeader{Revision: 42}, More: true, Count: 3}
	payload, err := proto.Marshal(response)
	require.NoError(t, err)
	wire := protowire.AppendBytes(protowire.AppendTag(nil, 1, protowire.BytesType), payload)
	message := &RangeStreamResponse{}
	require.NoError(t, message.UnmarshalVT(wire))
	require.True(t, proto.Equal(response, message.GetRangeResponse()))
	encoded, err := message.MarshalVT()
	require.NoError(t, err)
	require.Len(t, encoded, message.SizeVT())
	decoded := &RangeStreamResponse{}
	require.NoError(t, proto.Unmarshal(encoded, decoded))
	require.True(t, proto.Equal(message, decoded))
}
