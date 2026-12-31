package workerprotocol_test

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/bufbuild/protocompile"
	workerv1 "github.com/carolsimone/continuo/pkg/proto/worker/v1"
	"github.com/carolsimone/continuo/pkg/workerprotocol"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protodesc"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"
	"google.golang.org/protobuf/types/descriptorpb"
)

// contractDigests names, for each protocol version, the digest of the worker
// protocol's messages and service (contractDigest of pkg/proto/worker/v1) that
// version speaks. execution-controller accepts a worker of its own minor
// version or the one before, so during a rolling upgrade one side can run the
// previous build: a message either side starts to rely on must come with a new
// ProtocolVersion, which refuses the older peer.
var contractDigests = map[uint32]string{
	6: "sha256:53ef19c1d8069a851e8f04dcddda342fc0e933db66760886093039f6eb23a282",
	7: "sha256:862799227ff0d1a8a3b300adf93dbe18f602ab23bd801730e52b44747f126a4e",
	// Version 8 keeps version 7's messages: what changed is which log the
	// worker delivers of an attempt whose init container failed.
	8:  "sha256:862799227ff0d1a8a3b300adf93dbe18f602ab23bd801730e52b44747f126a4e",
	9:  "sha256:02915433e1cc828b18fdba7f44cb5aadb5faf8402f0410a59ae3abde01dd2fa2",
	10: "sha256:cff22f319c672d5c8a2a48b79d64ff47f0693d3411451838a6e0d94213eda80f",
	11: "sha256:0a039c1417cbc0a66446008f73f792ead99ca3314618f402966380250f6a8714",
	12: "sha256:6976588596d12447daaca29dd6935ad6cb59d493d4213eb4e4cc18c454d411a3",
	13: "sha256:6976588596d12447daaca29dd6935ad6cb59d493d4213eb4e4cc18c454d411a3",
	14: "sha256:49484bcaeb3a8e7044da1c8eb9722afade20e42b7ce26b6ad3bb187b91a07a68",
	15: "sha256:415d2adb64ed353576a5d304fe955cd9c455bf0da0058ed17f009542fcdc02fd",
	16: "sha256:a72ee72b6ccfa07b934d91af5631fda02f3d843faafb4ebd766d8f605bb3a60b",
	17: "sha256:0bf5f64a7f5826074064360e486acc4d5ea473e3fa9022b5f72011545d4aadbe",
	18: "sha256:26fb2b6b393cc10b2078ef7ec2bd6890946eab45805eaebe3fe832cb8c935011",
	19: "sha256:744023f4e3334caa1394663790a986282a791614d96610eb77ddadaa33e60a8b",
	// RecipeJob's machine_timeout_seconds needs no version of its own: a worker
	// that does not know it counts the start timeout and the deadline from the
	// Job's creation, as a recipe without it asks for.
	// Its size_group needs none either: a worker that does not know it gives
	// the Job no size, as it gives every Job, and a worker that reads none runs
	// the Job with its settings' default size.
	// Its asked_memory_bytes and asked_cpu_millicores need none: a worker that
	// does not know them runs the Job with its size, as it runs every Job.
	// Its memory_kills needs none: a worker that does not know it runs an attempt
	// that follows a memory kill with its size, as it runs every other.
	// Hello's max_job_sizes and the message of its own need none: an
	// execution-controller that is told no maximum Job size stores and
	// publishes none, so a release check judges no node by it.
	// AttemptTelemetry's memory_limit_bytes needs none: an execution-controller
	// that hears of no limit reports none, and one that does not know the field
	// drops it.
	20: "sha256:1428670ce9f84e3502ab5e58bc7e4127f8acd983de93efdb6a2fc354c15c239e",
	// Version 21 keeps version 20's messages: what changed is a recipe the
	// worker takes, one with the empty SQL step (workerprotocol.EmptyRunVersion).
	21: "sha256:1428670ce9f84e3502ab5e58bc7e4127f8acd983de93efdb6a2fc354c15c239e",
}

// A change to the worker protocol's messages or service comes with a new
// ProtocolVersion and the digest of the new contract recorded for it here.
// The only change that keeps the version is one an older peer may miss: a
// field no code reads yet, or one whose absence keeps the older behaviour, on
// the side that sends it and on the side that does not know it. Recording its
// digest under the current version says so in the diff, for the reviewer to
// check.
func TestTheWorkerContractChangesOnlyWithItsProtocolVersion(t *testing.T) {
	got := contractDigest(workerv1.File_proto_worker_v1_worker_proto)
	want, ok := contractDigests[workerprotocol.ProtocolVersion]
	if !ok {
		t.Fatalf("ProtocolVersion %d has no recorded contract digest: add %d: %q to contractDigests",
			workerprotocol.ProtocolVersion, workerprotocol.ProtocolVersion, got)
	}
	if got != want {
		t.Fatalf("pkg/proto/worker/v1/worker.proto changed, but ProtocolVersion is still %d: raise ProtocolVersion "+
			"(pkg/workerprotocol/protocol.go), say in its comment why an older peer is refused, and record %d: %q in contractDigests; "+
			"keep the version only when an older peer that misses the change behaves as it did before, and record the new digest under it",
			workerprotocol.ProtocolVersion, workerprotocol.ProtocolVersion+1, got)
	}
}

// workerProtoSource is the worker protocol's source, relative to pkg; the Go
// code of pkg/proto/worker/v1 is generated from it (pkg/generate_proto.sh).
const workerProtoSource = "proto/worker/v1/worker.proto"

// sourceDigest compiles path, relative to pkg, from its source and returns
// its contract digest.
func sourceDigest(t *testing.T, path string) string {
	t.Helper()
	compiler := protocompile.Compiler{Resolver: protocompile.WithStandardImports(&protocompile.SourceResolver{ImportPaths: []string{".."}})}
	files, err := compiler.Compile(context.Background(), path)
	if err != nil {
		t.Fatalf("compile %s: %v", path, err)
	}
	return contractDigest(files[0])
}

// The Go code of the worker protocol is generated from its current source:
// a change to worker.proto with no run of pkg/generate_proto.sh leaves the
// built components on the old contract, and the version guard reading the
// generated code would not see the change.
func TestTheWorkerContractsGoCodeIsGeneratedFromItsSource(t *testing.T) {
	if got, want := contractDigest(workerv1.File_proto_worker_v1_worker_proto), sourceDigest(t, workerProtoSource); got != want {
		t.Fatalf("pkg/proto/worker/v1's Go code does not match %s: run pkg/generate_proto.sh and commit what it writes", workerProtoSource)
	}
}

// A changed source moves the digest the freshness check compares, so an edit
// that was not generated fails it.
func TestAChangedSourceMovesItsDigest(t *testing.T) {
	raw, err := os.ReadFile(filepath.Join("..", workerProtoSource))
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	changed := filepath.Join(dir, "worker.proto")
	edited := strings.Replace(string(raw), "message ContainerEnd {", "message ContainerEnd {\n  string added_in_source = 99;", 1)
	if edited == string(raw) {
		t.Fatal("worker.proto declares no ContainerEnd")
	}
	if err := os.WriteFile(changed, []byte(edited), 0o600); err != nil { //nolint:gosec // G703: a file in the test's own temporary folder.
		t.Fatal(err)
	}
	compiler := protocompile.Compiler{Resolver: protocompile.WithStandardImports(&protocompile.SourceResolver{ImportPaths: []string{dir}})}
	files, err := compiler.Compile(context.Background(), "worker.proto")
	if err != nil {
		t.Fatalf("compile the changed source: %v", err)
	}
	if contractDigest(files[0]) == sourceDigest(t, workerProtoSource) {
		t.Fatal("a field added to the source keeps the digest")
	}
}

// The digest moves with every change on the wire (a field added to a message,
// a field's number moved, a method's streaming changed), and not with a
// comment.
func TestTheContractDigestFollowsTheWire(t *testing.T) {
	base := protodesc.ToFileDescriptorProto(workerv1.File_proto_worker_v1_worker_proto)
	digestOf := func(change func(*descriptorpb.FileDescriptorProto)) string {
		t.Helper()
		fdp := proto.Clone(base).(*descriptorpb.FileDescriptorProto)
		change(fdp)
		f, err := protodesc.NewFile(fdp, protoregistry.GlobalFiles)
		if err != nil {
			t.Fatalf("build the changed descriptor: %v", err)
		}
		return contractDigest(f)
	}
	containerEnd := func(fdp *descriptorpb.FileDescriptorProto) *descriptorpb.DescriptorProto {
		for _, m := range fdp.MessageType {
			if m.GetName() == "ContainerEnd" {
				return m
			}
		}
		t.Fatal("worker.proto declares no ContainerEnd")
		return nil
	}
	unchanged := digestOf(func(*descriptorpb.FileDescriptorProto) {})
	if unchanged != contractDigest(workerv1.File_proto_worker_v1_worker_proto) {
		t.Fatal("a rebuilt descriptor gives another digest than the generated one")
	}
	added := digestOf(func(fdp *descriptorpb.FileDescriptorProto) {
		m := containerEnd(fdp)
		m.Field = append(m.Field, &descriptorpb.FieldDescriptorProto{Name: proto.String("added"), JsonName: proto.String("added"),
			Number: proto.Int32(99), Label: descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL.Enum(),
			Type: descriptorpb.FieldDescriptorProto_TYPE_STRING.Enum()})
	})
	moved := digestOf(func(fdp *descriptorpb.FileDescriptorProto) { containerEnd(fdp).Field[0].Number = proto.Int32(98) })
	unpacked := digestOf(func(fdp *descriptorpb.FileDescriptorProto) {
		for _, m := range fdp.MessageType {
			for _, f := range m.Field {
				if f.GetLabel() == descriptorpb.FieldDescriptorProto_LABEL_REPEATED && f.GetType() == descriptorpb.FieldDescriptorProto_TYPE_UINT32 {
					f.Options = &descriptorpb.FieldOptions{Packed: proto.Bool(false)}
					return
				}
			}
		}
		t.Fatal("worker.proto declares no repeated uint32 field to unpack")
	})
	streamed := digestOf(func(fdp *descriptorpb.FileDescriptorProto) {
		m := fdp.Service[0].Method[0]
		m.ServerStreaming = proto.Bool(!m.GetServerStreaming())
	})
	commented := digestOf(func(fdp *descriptorpb.FileDescriptorProto) {
		fdp.SourceCodeInfo = &descriptorpb.SourceCodeInfo{Location: []*descriptorpb.SourceCodeInfo_Location{
			{Path: []int32{4, 0}, Span: []int32{1, 0, 1}, LeadingComments: proto.String(" another comment\n")}}}
	})
	if added == unchanged || moved == unchanged || unpacked == unchanged || streamed == unchanged {
		t.Errorf("a field added (%t), a field moved (%t), a field's packed encoding changed (%t) or a method's streaming changed (%t) keeps the digest",
			added == unchanged, moved == unchanged, unpacked == unchanged, streamed == unchanged)
	}
	if commented != unchanged {
		t.Error("a comment changes the digest")
	}
}

// contractDigest is a SHA-256 of what the file declares on the wire: each
// message and enum, nested ones included, in declaration order, with each
// field's name, number, kind, cardinality, oneof, the type it names and
// whether it is packed, each
// enum value's name and number, and each service method's name, types and
// streaming. Comments and options take no part.
func contractDigest(f protoreflect.FileDescriptor) string {
	var b strings.Builder
	var messages func(protoreflect.MessageDescriptors)
	enums := func(es protoreflect.EnumDescriptors) {
		for i := 0; i < es.Len(); i++ {
			e := es.Get(i)
			fmt.Fprintf(&b, "enum %s\n", e.FullName())
			for j := 0; j < e.Values().Len(); j++ {
				v := e.Values().Get(j)
				fmt.Fprintf(&b, "  value %s %d\n", v.Name(), v.Number())
			}
		}
	}
	messages = func(ms protoreflect.MessageDescriptors) {
		for i := 0; i < ms.Len(); i++ {
			m := ms.Get(i)
			fmt.Fprintf(&b, "message %s\n", m.FullName())
			for j := 0; j < m.Fields().Len(); j++ {
				fd := m.Fields().Get(j)
				typ := ""
				switch {
				case fd.Message() != nil:
					typ = string(fd.Message().FullName())
				case fd.Enum() != nil:
					typ = string(fd.Enum().FullName())
				}
				oneof := ""
				if o := fd.ContainingOneof(); o != nil {
					oneof = string(o.Name())
				}
				fmt.Fprintf(&b, "  field %s %d %s %s %s %s packed=%t\n", fd.Name(), fd.Number(), fd.Kind(), fd.Cardinality(), typ, oneof, fd.IsPacked())
			}
			enums(m.Enums())
			messages(m.Messages())
		}
	}
	enums(f.Enums())
	messages(f.Messages())
	for i := 0; i < f.Services().Len(); i++ {
		s := f.Services().Get(i)
		fmt.Fprintf(&b, "service %s\n", s.FullName())
		for j := 0; j < s.Methods().Len(); j++ {
			m := s.Methods().Get(j)
			fmt.Fprintf(&b, "  method %s %s %s %t %t\n", m.Name(), m.Input().FullName(), m.Output().FullName(),
				m.IsStreamingClient(), m.IsStreamingServer())
		}
	}
	sum := sha256.Sum256([]byte(b.String()))
	return "sha256:" + hex.EncodeToString(sum[:])
}
