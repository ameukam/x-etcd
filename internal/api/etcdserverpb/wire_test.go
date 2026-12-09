package etcdserverpb_test

import (
	"bytes"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"reflect"
	"testing"

	"google.golang.org/protobuf/encoding/protowire"

	"github.com/ameukam/x-etcd/internal/api/authpb"
	pb "github.com/ameukam/x-etcd/internal/api/etcdserverpb"
	"github.com/ameukam/x-etcd/internal/api/mvccpb"
	"github.com/ameukam/x-etcd/internal/api/wire"
)

func TestWireRoundTripAndSizeInvariant(t *testing.T) {
	hdr := &pb.ResponseHeader{ClusterId: 123456789, MemberId: 42, Revision: 99999, RaftTerm: 7}
	kv := &mvccpb.KeyValue{
		Key:            []byte("/registry/pods/default/p1"),
		CreateRevision: 10,
		ModRevision:    42,
		Version:        3,
		Value:          []byte("payload-bytes"),
		Lease:          777,
	}
	ev := &mvccpb.Event{Type: mvccpb.DELETE, Kv: kv, PrevKv: &mvccpb.KeyValue{Key: []byte("/k"), Value: []byte("old")}}
	mem := &pb.Member{ID: 3, Name: "n3", PeerURLs: []string{"http://127.0.0.1:2380"}, ClientURLs: []string{"http://127.0.0.1:2379"}, IsLearner: true}
	perm := &authpb.Permission{PermType: authpb.READWRITE, Key: []byte("/a"), RangeEnd: []byte("/z")}

	cases := []struct {
		name string
		msg  wire.WireMessage
		zero func() wire.WireMessage
	}{
		{"KeyValue", kv, func() wire.WireMessage { return &mvccpb.KeyValue{} }},
		{"KeyValue_empty", &mvccpb.KeyValue{}, func() wire.WireMessage { return &mvccpb.KeyValue{} }},
		{"Event", ev, func() wire.WireMessage { return &mvccpb.Event{} }},
		{"UserAddOptions", &authpb.UserAddOptions{NoPassword: true}, func() wire.WireMessage { return &authpb.UserAddOptions{} }},
		{"Permission", perm, func() wire.WireMessage { return &authpb.Permission{} }},
		{"ResponseHeader", hdr, func() wire.WireMessage { return &pb.ResponseHeader{} }},
		{"RangeRequest", &pb.RangeRequest{
			Key: []byte("/a"), RangeEnd: []byte("/z"), Limit: 500, Revision: -1,
			SortOrder: pb.RangeRequest_DESCEND, SortTarget: pb.RangeRequest_MOD,
			Serializable: true, KeysOnly: true, CountOnly: true,
			MinModRevision: 1, MaxModRevision: 100, MinCreateRevision: 2, MaxCreateRevision: 99,
		}, func() wire.WireMessage { return &pb.RangeRequest{} }},
		{"RangeResponse", &pb.RangeResponse{Header: hdr, Kvs: []*mvccpb.KeyValue{kv}, More: true, Count: 65000}, func() wire.WireMessage { return &pb.RangeResponse{} }},
		{"PutRequest", &pb.PutRequest{Key: []byte("/k"), Value: []byte("v"), Lease: -5, PrevKv: true, IgnoreValue: true, IgnoreLease: true}, func() wire.WireMessage { return &pb.PutRequest{} }},
		{"PutResponse", &pb.PutResponse{Header: hdr, PrevKv: kv}, func() wire.WireMessage { return &pb.PutResponse{} }},
		{"DeleteRangeRequest", &pb.DeleteRangeRequest{Key: []byte("/a"), RangeEnd: []byte("/b"), PrevKv: true}, func() wire.WireMessage { return &pb.DeleteRangeRequest{} }},
		{"DeleteRangeResponse", &pb.DeleteRangeResponse{Header: hdr, Deleted: 5, PrevKvs: []*mvccpb.KeyValue{kv}}, func() wire.WireMessage { return &pb.DeleteRangeResponse{} }},
		{"TxnRequest_nested_all_compares", &pb.TxnRequest{
			Compare: []*pb.Compare{
				{Result: pb.Compare_EQUAL, Target: pb.Compare_VERSION, Key: []byte("/k1"), TargetUnion: &pb.Compare_Version{Version: 3}, RangeEnd: []byte("/k2")},
				{Result: pb.Compare_GREATER, Target: pb.Compare_CREATE, Key: []byte("/k1"), TargetUnion: &pb.Compare_CreateRevision{CreateRevision: -1}},
				{Result: pb.Compare_LESS, Target: pb.Compare_MOD, Key: []byte("/k1"), TargetUnion: &pb.Compare_ModRevision{ModRevision: 99}},
				{Result: pb.Compare_NOT_EQUAL, Target: pb.Compare_VALUE, Key: []byte("/k1"), TargetUnion: &pb.Compare_Value{Value: []byte("abc")}},
				{Result: pb.Compare_EQUAL, Target: pb.Compare_LEASE, Key: []byte("/k1"), TargetUnion: &pb.Compare_Lease{Lease: 42}},
			},
			Success: []*pb.RequestOp{
				{Request: &pb.RequestOp_RequestRange{RequestRange: &pb.RangeRequest{Key: []byte("/r")}}},
				{Request: &pb.RequestOp_RequestPut{RequestPut: &pb.PutRequest{Key: []byte("/p"), Value: []byte("v")}}},
				{Request: &pb.RequestOp_RequestDeleteRange{RequestDeleteRange: &pb.DeleteRangeRequest{Key: []byte("/d")}}},
			},
			Failure: []*pb.RequestOp{
				{Request: &pb.RequestOp_RequestTxn{RequestTxn: &pb.TxnRequest{
					Success: []*pb.RequestOp{{Request: &pb.RequestOp_RequestRange{RequestRange: &pb.RangeRequest{Key: []byte("/nested")}}}},
				}}},
			},
		}, func() wire.WireMessage { return &pb.TxnRequest{} }},
		{"TxnResponse", &pb.TxnResponse{
			Header: hdr, Succeeded: true,
			Responses: []*pb.ResponseOp{
				{Response: &pb.ResponseOp_ResponseRange{ResponseRange: &pb.RangeResponse{Header: hdr, Count: 1}}},
				{Response: &pb.ResponseOp_ResponsePut{ResponsePut: &pb.PutResponse{Header: hdr}}},
				{Response: &pb.ResponseOp_ResponseDeleteRange{ResponseDeleteRange: &pb.DeleteRangeResponse{Header: hdr, Deleted: 2}}},
				{Response: &pb.ResponseOp_ResponseTxn{ResponseTxn: &pb.TxnResponse{Header: hdr, Succeeded: false}}},
			},
		}, func() wire.WireMessage { return &pb.TxnResponse{} }},
		{"CompactionRequest", &pb.CompactionRequest{Revision: 500, Physical: true}, func() wire.WireMessage { return &pb.CompactionRequest{} }},
		{"WatchRequest_create", &pb.WatchRequest{RequestUnion: &pb.WatchRequest_CreateRequest{CreateRequest: &pb.WatchCreateRequest{
			Key: []byte("/w/"), RangeEnd: []byte("/w0"), StartRevision: 10, ProgressNotify: true,
			Filters: []pb.WatchCreateRequest_FilterType{pb.WatchCreateRequest_NOPUT, pb.WatchCreateRequest_NODELETE},
			PrevKv:  true, WatchId: 7, Fragment: true,
		}}}, func() wire.WireMessage { return &pb.WatchRequest{} }},
		{"WatchRequest_cancel", &pb.WatchRequest{RequestUnion: &pb.WatchRequest_CancelRequest{CancelRequest: &pb.WatchCancelRequest{WatchId: 7}}}, func() wire.WireMessage { return &pb.WatchRequest{} }},
		{"WatchResponse", &pb.WatchResponse{Header: hdr, WatchId: 7, Created: true, Canceled: true, CompactRevision: 5, CancelReason: "done", Fragment: true, Events: []*mvccpb.Event{ev}}, func() wire.WireMessage { return &pb.WatchResponse{} }},
		{"LeaseGrantRequest", &pb.LeaseGrantRequest{TTL: 30, ID: 99}, func() wire.WireMessage { return &pb.LeaseGrantRequest{} }},
		{"LeaseGrantResponse", &pb.LeaseGrantResponse{Header: hdr, ID: 99, TTL: 30, Error: "none"}, func() wire.WireMessage { return &pb.LeaseGrantResponse{} }},
		{"LeaseRevokeRequest", &pb.LeaseRevokeRequest{ID: 99}, func() wire.WireMessage { return &pb.LeaseRevokeRequest{} }},
		{"LeaseKeepAliveRequest", &pb.LeaseKeepAliveRequest{ID: 99}, func() wire.WireMessage { return &pb.LeaseKeepAliveRequest{} }},
		{"LeaseKeepAliveResponse", &pb.LeaseKeepAliveResponse{Header: hdr, ID: 99, TTL: 29}, func() wire.WireMessage { return &pb.LeaseKeepAliveResponse{} }},
		{"LeaseTimeToLiveRequest", &pb.LeaseTimeToLiveRequest{ID: 99, Keys: true}, func() wire.WireMessage { return &pb.LeaseTimeToLiveRequest{} }},
		{"LeaseTimeToLiveResponse", &pb.LeaseTimeToLiveResponse{Header: hdr, ID: 99, TTL: -1, GrantedTTL: 30, Keys: [][]byte{[]byte("/a"), []byte("/b")}}, func() wire.WireMessage { return &pb.LeaseTimeToLiveResponse{} }},
		{"LeaseLeasesResponse", &pb.LeaseLeasesResponse{Header: hdr, Leases: []*pb.LeaseStatus{{ID: 1}, {ID: 2}}}, func() wire.WireMessage { return &pb.LeaseLeasesResponse{} }},
		{"MemberAddRequest", &pb.MemberAddRequest{PeerURLs: []string{"http://1.2.3.4:2380"}, IsLearner: true}, func() wire.WireMessage { return &pb.MemberAddRequest{} }},
		{"MemberAddResponse", &pb.MemberAddResponse{Header: hdr, Member: mem, Members: []*pb.Member{mem}}, func() wire.WireMessage { return &pb.MemberAddResponse{} }},
		{"MemberUpdateRequest", &pb.MemberUpdateRequest{ID: 3, PeerURLs: []string{"http://5.6.7.8:2380"}}, func() wire.WireMessage { return &pb.MemberUpdateRequest{} }},
		{"MemberListRequest", &pb.MemberListRequest{Linearizable: true}, func() wire.WireMessage { return &pb.MemberListRequest{} }},
		{"MemberListResponse", &pb.MemberListResponse{Header: hdr, Members: []*pb.Member{mem}}, func() wire.WireMessage { return &pb.MemberListResponse{} }},
		{"AlarmRequest", &pb.AlarmRequest{Action: pb.AlarmRequest_ACTIVATE, MemberID: 3, Alarm: pb.AlarmType_NOSPACE}, func() wire.WireMessage { return &pb.AlarmRequest{} }},
		{"AlarmResponse", &pb.AlarmResponse{Header: hdr, Alarms: []*pb.AlarmMember{{MemberID: 3, Alarm: pb.AlarmType_NOSPACE}}}, func() wire.WireMessage { return &pb.AlarmResponse{} }},
		{"StatusResponse", &pb.StatusResponse{
			Header: hdr, Version: "3.7.3-xetcd", DbSize: 4096, Leader: 1, RaftIndex: 100, RaftTerm: 2,
			RaftAppliedIndex: 99, Errors: []string{"e1"}, DbSizeInUse: 2048, IsLearner: true, StorageVersion: "3.7.0", DbSizeQuota: 8192,
		}, func() wire.WireMessage { return &pb.StatusResponse{} }},
		{"HashKVRequest", &pb.HashKVRequest{Revision: 42}, func() wire.WireMessage { return &pb.HashKVRequest{} }},
		{"HashKVResponse", &pb.HashKVResponse{Header: hdr, Hash: 0xdeadbeef, CompactRevision: 10, HashRevision: 42}, func() wire.WireMessage { return &pb.HashKVResponse{} }},
		{"SnapshotResponse", &pb.SnapshotResponse{Header: hdr, RemainingBytes: 1024, Blob: []byte("snap"), Version: "3.7"}, func() wire.WireMessage { return &pb.SnapshotResponse{} }},
		{"MoveLeaderRequest", &pb.MoveLeaderRequest{TargetID: 2}, func() wire.WireMessage { return &pb.MoveLeaderRequest{} }},
		{"DowngradeRequest", &pb.DowngradeRequest{Action: 1, Version: "3.6"}, func() wire.WireMessage { return &pb.DowngradeRequest{} }},
		{"DowngradeResponse", &pb.DowngradeResponse{Header: hdr, Version: "3.6"}, func() wire.WireMessage { return &pb.DowngradeResponse{} }},
		{"AuthStatusResponse", &pb.AuthStatusResponse{Header: hdr, Enabled: true, AuthRevision: 5}, func() wire.WireMessage { return &pb.AuthStatusResponse{} }},
		{"AuthenticateRequest", &pb.AuthenticateRequest{Name: "root", Password: "pw"}, func() wire.WireMessage { return &pb.AuthenticateRequest{} }},
		{"AuthenticateResponse", &pb.AuthenticateResponse{Header: hdr, Token: "tok.123"}, func() wire.WireMessage { return &pb.AuthenticateResponse{} }},
		{"AuthUserAddRequest", &pb.AuthUserAddRequest{Name: "bob", Password: "pw", Options: &authpb.UserAddOptions{NoPassword: true}, HashedPassword: "h"}, func() wire.WireMessage { return &pb.AuthUserAddRequest{} }},
		{"AuthUserGetResponse", &pb.AuthUserGetResponse{Header: hdr, Roles: []string{"r1", "r2"}}, func() wire.WireMessage { return &pb.AuthUserGetResponse{} }},
		{"AuthUserChangePasswordRequest", &pb.AuthUserChangePasswordRequest{Name: "bob", Password: "p2", HashedPassword: "h2"}, func() wire.WireMessage { return &pb.AuthUserChangePasswordRequest{} }},
		{"AuthRoleGetResponse", &pb.AuthRoleGetResponse{Header: hdr, Perm: []*authpb.Permission{perm}}, func() wire.WireMessage { return &pb.AuthRoleGetResponse{} }},
		{"AuthRoleGrantPermissionRequest", &pb.AuthRoleGrantPermissionRequest{Name: "r1", Perm: perm}, func() wire.WireMessage { return &pb.AuthRoleGrantPermissionRequest{} }},
		{"AuthRoleRevokePermissionRequest", &pb.AuthRoleRevokePermissionRequest{Role: "r1", Key: []byte("/a"), RangeEnd: []byte("/z")}, func() wire.WireMessage { return &pb.AuthRoleRevokePermissionRequest{} }},
	}
	goldenRaw, err := os.ReadFile("testdata/golden.json")
	if err != nil {
		t.Fatalf("read golden.json: %v", err)
	}
	var golden map[string]string
	if err := json.Unmarshal(goldenRaw, &golden); err != nil {
		t.Fatalf("unmarshal golden.json: %v", err)
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			sz := tc.msg.SizeVT()
			raw := make([]byte, sz)
			written := tc.msg.MarshalToVT(raw)
			if written != sz {
				t.Fatalf("SizeVT=%d != MarshalToVT=%d", sz, written)
			}
			// Verify against real upstream go.etcd.io/etcd/api/v3@v3.7.3 golden wire bytes.
			if hexStr, ok := golden[tc.name]; ok {
				wantWire, err := hex.DecodeString(hexStr)
				if err != nil {
					t.Fatalf("bad golden hex: %v", err)
				}
				fromGolden := tc.zero()
				if err := fromGolden.UnmarshalVT(wantWire); err != nil {
					t.Fatalf("UnmarshalVT(upstream golden): %v", err)
				}
				if !reflect.DeepEqual(fromGolden, tc.msg) {
					t.Fatalf("upstream golden decode mismatch:\ngot:  %+v\nwant: %+v", fromGolden, tc.msg)
				}
				if !bytes.Equal(raw, wantWire) {
					t.Fatalf("wire bytes differ from upstream etcd v3.7.3:\ngot:  %x\nwant: %x", raw, wantWire)
				}
			}
			// Append an unknown field (tag 999, varint 12345) to verify SkipField on every message.
			withUnknown := protowire.AppendTag(append([]byte(nil), raw...), 999, protowire.VarintType)
			withUnknown = protowire.AppendVarint(withUnknown, 12345)

			got := tc.zero()
			if err := got.UnmarshalVT(withUnknown); err != nil {
				t.Fatalf("UnmarshalVT: %v", err)
			}
			if !reflect.DeepEqual(got, tc.msg) {
				t.Fatalf("round-trip mismatch:\ngot:  %+v\nwant: %+v", got, tc.msg)
			}
			reRaw, err := wire.Marshal(got)
			if err != nil {
				t.Fatalf("re-Marshal: %v", err)
			}
			if !bytes.Equal(reRaw, raw) {
				t.Fatalf("non-deterministic marshal: len %d vs %d", len(reRaw), len(raw))
			}
		})
	}
}

func TestWatchCreateRequestPackedFilters(t *testing.T) {
	// Verify proto3 packed repeated enum (wire type BytesType on field 5) decodes identically.
	var packed []byte
	packed = protowire.AppendVarint(packed, uint64(pb.WatchCreateRequest_NOPUT))
	packed = protowire.AppendVarint(packed, uint64(pb.WatchCreateRequest_NODELETE))
	var wireBytes []byte
	wireBytes = wire.AppendBytesField(wireBytes, 1, []byte("/k"))
	wireBytes = wire.AppendBytesField(wireBytes, 5, packed)

	var req pb.WatchCreateRequest
	if err := req.UnmarshalVT(wireBytes); err != nil {
		t.Fatalf("UnmarshalVT packed filters: %v", err)
	}
	if len(req.Filters) != 2 || req.Filters[0] != pb.WatchCreateRequest_NOPUT || req.Filters[1] != pb.WatchCreateRequest_NODELETE {
		t.Fatalf("unexpected packed filters: %+v", req.Filters)
	}
}

func TestRangeStreamResponseRoundTrip(t *testing.T) {
	in := &pb.RangeStreamResponse{
		RangeResponse: &pb.RangeResponse{
			Header: &pb.ResponseHeader{ClusterId: 7, MemberId: 2, Revision: 42, RaftTerm: 3},
			Kvs: []*mvccpb.KeyValue{
				{Key: []byte("/a"), Value: []byte("1"), CreateRevision: 10, ModRevision: 42, Version: 2},
			},
			More:  true,
			Count: 99,
		},
	}
	raw, err := wire.Marshal(in)
	if err != nil {
		t.Fatalf("Marshal RangeStreamResponse: %v", err)
	}
	var out pb.RangeStreamResponse
	if err := wire.Unmarshal(raw, &out); err != nil {
		t.Fatalf("Unmarshal RangeStreamResponse: %v", err)
	}
	if out.RangeResponse == nil || out.RangeResponse.Header == nil {
		t.Fatalf("missing RangeResponse/Header: %+v", out)
	}
	if out.RangeResponse.Header.Revision != 42 || out.RangeResponse.Count != 99 || !out.RangeResponse.More {
		t.Fatalf("unexpected RangeStreamResponse fields: %+v", out.RangeResponse)
	}
	if len(out.RangeResponse.Kvs) != 1 || string(out.RangeResponse.Kvs[0].Key) != "/a" || string(out.RangeResponse.Kvs[0].Value) != "1" {
		t.Fatalf("unexpected Kvs: %+v", out.RangeResponse.Kvs)
	}
}

func TestRangeResponseMarshalChunkedByteIdentical(t *testing.T) {
	val := bytes.Repeat([]byte("k"), 1536)
	bigVal := bytes.Repeat([]byte("B"), (1<<20)+512) // >1 MiB single KV edge case
	resp := &pb.RangeResponse{
		Header: &pb.ResponseHeader{ClusterId: 7, MemberId: 2, Revision: 12345, RaftTerm: 3},
		More:   true,
		Count:  2001,
		Kvs:    make([]*mvccpb.KeyValue, 0, 2001),
	}
	for i := range 2000 {
		resp.Kvs = append(resp.Kvs, &mvccpb.KeyValue{
			Key: fmt.Appendf(nil, "/registry/pods/default/pod-%05d", i), Value: val,
			CreateRevision: int64(i + 1), ModRevision: int64(i + 10), Version: 2,
		})
	}
	resp.Kvs = append(resp.Kvs, &mvccpb.KeyValue{
		Key: []byte("/registry/pods/default/huge"), Value: bigVal,
		CreateRevision: 9999, ModRevision: 9999, Version: 1,
	})

	want, err := wire.Marshal(resp)
	if err != nil {
		t.Fatalf("wire.Marshal: %v", err)
	}
	bufs, err := wire.Codec().Marshal(resp)
	if err != nil {
		t.Fatalf("Codec.Marshal: %v", err)
	}
	if len(bufs) < 3 {
		t.Fatalf("expected multi-chunk BufferSlice (>=3 chunks), got %d", len(bufs))
	}
	got := bufs.Materialize()
	bufs.Free()
	if !bytes.Equal(got, want) {
		t.Fatalf("MarshalChunked bytes differ from MarshalToVT: got len=%d want len=%d", len(got), len(want))
	}
}

func BenchmarkCodecRangeResponse500x20KB_InTree(b *testing.B) {
	val := bytes.Repeat([]byte("a"), 20*1024)
	resp := &pb.RangeResponse{
		Header: &pb.ResponseHeader{ClusterId: 1, MemberId: 1, Revision: 500, RaftTerm: 1},
		Count:  500,
	}
	for i := range 500 {
		resp.Kvs = append(resp.Kvs, &mvccpb.KeyValue{
			Key: []byte(fmt.Sprintf("/registry/pods/default/pod-%04d", i)), Value: val,
			CreateRevision: int64(i + 1), ModRevision: int64(i + 1), Version: 1,
		})
	}
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		raw, err := wire.Marshal(resp)
		if err != nil {
			b.Fatal(err)
		}
		var out pb.RangeResponse
		if err := wire.Unmarshal(raw, &out); err != nil {
			b.Fatal(err)
		}
	}
}
