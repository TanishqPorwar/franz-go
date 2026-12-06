package srproto

import (
	"context"
	"strings"
	"testing"

	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/types/dynamicpb"
)

// TestDecodeNewDynamicFallback covers the dynamic-consumer path: a record
// written with a schema whose generated Go type is not linked into this binary
// still decodes, into a dynamicpb message that marshals to JSON. This is how a
// consumer reads any schema id, as kcl does.
func TestDecodeNewDynamicFallback(t *testing.T) {
	t.Parallel()

	// A message type that is deliberately not generated into any linked Go
	// package, so it is absent from protoregistry.GlobalTypes.
	const schema = `syntax = "proto3";
package dyn.only;
message Unlinked {
  string name = 1;
  int32 n = 2;
}`
	reg := newRegistry(t)
	reg.SeedSchema("dyn-value", 1, 100, protoSchema(schema))
	cl := reg.client(t)
	ctx := context.Background()

	// Build a record of that unlinked type by compiling the schema and filling
	// a dynamic message, exactly what a producer without the Go type would do.
	fd, err := parseSchema(ctx, schema, nil, nil)
	if err != nil {
		t.Fatalf("parseSchema: %v", err)
	}
	md, err := messageDescriptorAt(fd, []int{0})
	if err != nil {
		t.Fatalf("messageDescriptorAt: %v", err)
	}
	src := dynamicpb.NewMessage(md)
	src.Set(md.Fields().ByName("name"), protoreflect.ValueOfString("gadget"))
	src.Set(md.Fields().ByName("n"), protoreflect.ValueOfInt32(7))
	b := frame(t, 100, []int{0}, src)

	// Without DynamicFallback there is no Go type to decode into, so it fails.
	if _, err := newDeser(t, cl).DecodeNew(ctx, b); err == nil {
		t.Fatal("DecodeNew succeeded with no registered type and no DynamicFallback")
	}

	// With it, the record decodes into a dynamic message.
	got, err := newDeser(t, cl, DynamicFallback()).DecodeNew(ctx, b)
	if err != nil {
		t.Fatalf("DecodeNew: %v", err)
	}
	dm, ok := got.(*dynamicpb.Message)
	if !ok {
		t.Fatalf("DecodeNew returned %T, want *dynamicpb.Message", got)
	}
	// The decoded message carries the decoder's own compilation of the schema,
	// so read it through its own descriptor, not the test's.
	gmd := dm.Descriptor()
	if name := dm.Get(gmd.Fields().ByName("name")).String(); name != "gadget" {
		t.Errorf("name = %q, want %q", name, "gadget")
	}
	if n := dm.Get(gmd.Fields().ByName("n")).Int(); n != 7 {
		t.Errorf("n = %d, want 7", n)
	}

	// And it marshals to JSON, the dynamic-consumer payload.
	j, err := protojson.Marshal(got)
	if err != nil {
		t.Fatalf("protojson.Marshal: %v", err)
	}
	if !strings.Contains(string(j), "gadget") {
		t.Errorf("JSON %s does not contain the decoded value", j)
	}
}
