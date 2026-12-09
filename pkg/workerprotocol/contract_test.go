package workerprotocol_test

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"strings"
	"testing"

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
// previous build: a message either side starts to send or to rely on must come
// with a new ProtocolVersion, which refuses the older peer.
var contractDigests = map[uint32]string{
	6: "sha256:fe3100f09bdfe088b9cb93513a949738f5a1ece46bd64504e2c97b71af936f15",
}

// A change to the worker protocol's messages or service comes with a new
// ProtocolVersion and the digest of the new contract recorded for it here.
// The only change that keeps the version is one no side relies on yet (a
// field written and read by no code); recording its digest under the current
// version says so in the diff, for the reviewer to check.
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
			"keep the version only when no side relies on the change yet, and record the new digest under it",
			workerprotocol.ProtocolVersion, workerprotocol.ProtocolVersion+1, got)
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
	streamed := digestOf(func(fdp *descriptorpb.FileDescriptorProto) {
		m := fdp.Service[0].Method[0]
		m.ServerStreaming = proto.Bool(!m.GetServerStreaming())
	})
	commented := digestOf(func(fdp *descriptorpb.FileDescriptorProto) {
		fdp.SourceCodeInfo = &descriptorpb.SourceCodeInfo{Location: []*descriptorpb.SourceCodeInfo_Location{
			{Path: []int32{4, 0}, Span: []int32{1, 0, 1}, LeadingComments: proto.String(" another comment\n")}}}
	})
	if added == unchanged || moved == unchanged || streamed == unchanged {
		t.Errorf("a field added (%t), a field moved (%t) or a method's streaming changed (%t) keeps the digest",
			added == unchanged, moved == unchanged, streamed == unchanged)
	}
	if commented != unchanged {
		t.Error("a comment changes the digest")
	}
}

// contractDigest is a SHA-256 of what the file declares on the wire: each
// message and enum, nested ones included, in declaration order, with each
// field's name, number, kind, cardinality, oneof and the type it names, each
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
				fmt.Fprintf(&b, "  field %s %d %s %s %s %s\n", fd.Name(), fd.Number(), fd.Kind(), fd.Cardinality(), typ, oneof)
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
