// Package srproto decodes protobuf messages written in the Confluent schema
// registry wire format: a magic byte, the schema id, the message index path,
// and then the protobuf payload.
//
// It is an implementation of the registry-driven serde interfaces in
// [github.com/twmb/franz-go/pkg/sr], which own subject naming, schema id
// resolution, and the wire framing. This package supplies the protobuf half:
// compiling schema text into descriptors and marshaling.
//
// # Imports
//
// Schema text is compiled with the protobuf files linked into this binary, by
// way of protoregistry.GlobalFiles, plus the well-known google/protobuf
// types. A schema that imports something else, such as google/type/latlng.proto
// or confluent/meta.proto, resolves only if the generated Go package for it is
// linked in. On the decode path this is automatic, because the message being
// decoded is registered and its generated file imports whatever its schema
// imports. Otherwise blank-import the package:
//
//	import _ "google.golang.org/genproto/googleapis/type/latlng"
//
// or pass the file's text with the [Imports] option.
package srproto

import (
	"context"
	"errors"
	"fmt"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"
	"google.golang.org/protobuf/types/dynamicpb"

	"github.com/twmb/franz-go/pkg/sr"
)

// Deserializer decodes Confluent schema-registry framed protobuf payloads. It
// is safe for concurrent use.
//
// Decode strips the wire header and unmarshals into the value the caller
// passes. By default it does not check that the schema id and message indexes
// describe that value, and so makes no registry request at all; pass
// [VerifyDecode] to make it check. DecodeNew always resolves the schema id and
// message indexes, because it has to pick the type.
type Deserializer struct {
	core *sr.Deserializer
	dec  *decoder
}

// NewDeserializer returns a Deserializer for cl.
func NewDeserializer(cl *sr.Client, opts ...Opt) (*Deserializer, error) {
	if cl == nil {
		return nil, errors.New("schema registry client is required")
	}
	cfg := newCfg(opts)
	if cfg.types == nil {
		cfg.types = new(protoregistry.Types)
	}
	dec := &decoder{
		types:   cfg.types,
		imports: cfg.imports,
		verify:  cfg.verifyDecode,
		dynamic: cfg.dynamicFallback,
		files:   newLRU[schemaRef, protoreflect.FileDescriptor](maxCacheEntries),
	}
	core, err := sr.NewDeserializer(cl, dec)
	if err != nil {
		return nil, err
	}
	return &Deserializer{core: core, dec: dec}, nil
}

// RegisterMessage registers a generated protobuf message type for DecodeNew.
//
// Generated code already registers itself in protoregistry.GlobalTypes, which
// DecodeNew falls back to, so this is only needed for types that are not
// globally registered or to restrict which types may be decoded.
func (d *Deserializer) RegisterMessage(msg proto.Message) error {
	if msg == nil {
		return errors.New("nil protobuf message")
	}
	return d.dec.types.RegisterMessage(msg.ProtoReflect().Type())
}

// Decode unmarshals b into msg. The caller must pass the correct concrete
// type; the schema id and message indexes are not checked against msg unless
// the Deserializer was built with [VerifyDecode].
func (d *Deserializer) Decode(ctx context.Context, b []byte, msg proto.Message) error {
	if msg == nil {
		return errors.New("nil protobuf message")
	}
	return d.core.Decode(ctx, b, msg)
}

// DecodeNew unmarshals b into a new message instance looked up by schema id
// and message indexes. Types are resolved from any registry passed to
// [MessageTypes] and from types added with RegisterMessage, then from
// protoregistry.GlobalTypes.
func (d *Deserializer) DecodeNew(ctx context.Context, b []byte) (proto.Message, error) {
	v, err := d.core.DecodeNew(ctx, b)
	if err != nil {
		return nil, err
	}
	return v.(proto.Message), nil
}

// DecodeHeader is Decode for a record whose schema reference is carried in a
// Kafka record header (the __key_schema_id or __value_schema_id value) rather
// than in front of the payload. ref is that header value; payload is the bare
// message.
func (d *Deserializer) DecodeHeader(ctx context.Context, ref, payload []byte, msg proto.Message) error {
	if msg == nil {
		return errors.New("nil protobuf message")
	}
	return d.core.DecodeHeader(ctx, ref, payload, msg)
}

// DecodeHeaderNew is DecodeNew for the record-header framing; see DecodeHeader.
func (d *Deserializer) DecodeHeaderNew(ctx context.Context, ref, payload []byte) (proto.Message, error) {
	v, err := d.core.DecodeHeaderNew(ctx, ref, payload)
	if err != nil {
		return nil, err
	}
	return v.(proto.Message), nil
}

// decoder is the sr.Decoder half: everything protobuf-specific about
// turning a framed record back into a message.
type decoder struct {
	types   *protoregistry.Types
	imports map[string]string
	verify  bool
	dynamic bool

	files  *lru[schemaRef, protoreflect.FileDescriptor]
	flight flight[schemaRef, protoreflect.FileDescriptor]
}

// schemaRef identifies the schema a record was written with, by numeric id or,
// when the reference travelled in a record header, by GUID. It keys the
// compiled-descriptor cache so the two forms do not collide.
type schemaRef struct {
	id   int
	guid string
}

func refOf(w sr.WirePayload) schemaRef { return schemaRef{id: w.ID, guid: w.GUID} }

func (r schemaRef) String() string {
	if r.guid != "" {
		return fmt.Sprintf("guid %s", r.guid)
	}
	return fmt.Sprintf("id %d", r.id)
}

// errNotRegistered marks "no Go type for this message name" so DecodeNew can
// choose the dynamicpb fallback when [DynamicFallback] is set.
var errNotRegistered = errors.New("message type not registered")

var (
	_ sr.Decoder = (*decoder)(nil)
	_ sr.Indexed = (*decoder)(nil)
)

// UsesMessageIndex reports that the protobuf wire format writes a Confluent
// message index after the schema id, so the Deserializer decodes one.
func (d *decoder) UsesMessageIndex() bool { return true }

func (d *decoder) Unmarshal(ctx context.Context, w sr.WirePayload, s sr.SchemaLoader, v any) error {
	msg, ok := v.(proto.Message)
	if !ok {
		return fmt.Errorf("cannot decode into %T, want a proto.Message", v)
	}
	if d.verify {
		md, err := d.messageDescriptor(ctx, w, s)
		if err != nil {
			return err
		}
		want := msg.ProtoReflect().Descriptor().FullName()
		if got := md.FullName(); got != want {
			return fmt.Errorf("record was encoded as %q (schema %s, index %v) but is being decoded into %q", got, refOf(w), w.Index, want)
		}
	}
	return proto.Unmarshal(w.Payload, msg)
}

func (d *decoder) UnmarshalNew(ctx context.Context, w sr.WirePayload, s sr.SchemaLoader) (any, error) {
	md, err := d.messageDescriptor(ctx, w, s)
	if err != nil {
		return nil, err
	}
	mt, err := d.findMessage(md.FullName())
	if err != nil {
		// With DynamicFallback, a message whose Go type is not linked in still
		// decodes, into a dynamicpb message that marshals to JSON via
		// protojson. This is how a dynamic consumer reads any schema id.
		if d.dynamic && errors.Is(err, errNotRegistered) {
			msg := dynamicpb.NewMessage(md)
			if err := proto.Unmarshal(w.Payload, msg); err != nil {
				return nil, err
			}
			return msg, nil
		}
		return nil, err
	}
	msg := mt.New().Interface()
	if err := proto.Unmarshal(w.Payload, msg); err != nil {
		return nil, err
	}
	return msg, nil
}

func (d *decoder) findMessage(name protoreflect.FullName) (protoreflect.MessageType, error) {
	mt, err := d.types.FindMessageByName(name)
	if err == nil {
		return mt, nil
	}
	if !errors.Is(err, protoregistry.NotFound) {
		return nil, err
	}
	mt, err = protoregistry.GlobalTypes.FindMessageByName(name)
	if err != nil {
		if errors.Is(err, protoregistry.NotFound) {
			return nil, fmt.Errorf("message type %q is not registered: import the generated Go package for it, add it with RegisterMessage, or set DynamicFallback: %w", name, errNotRegistered)
		}
		return nil, err
	}
	return mt, nil
}

func (d *decoder) messageDescriptor(ctx context.Context, w sr.WirePayload, s sr.SchemaLoader) (protoreflect.MessageDescriptor, error) {
	fd, err := d.fileFor(ctx, w, s)
	if err != nil {
		return nil, err
	}
	return messageDescriptorAt(fd, w.Index)
}

// fileFor compiles the schema behind a value's reference (id or GUID), caching
// the descriptor. The schema text itself is cached by the core; this caches
// the compilation, which is the expensive half.
func (d *decoder) fileFor(ctx context.Context, w sr.WirePayload, s sr.SchemaLoader) (protoreflect.FileDescriptor, error) {
	ref := refOf(w)
	if fd, ok := d.files.get(ref); ok {
		return fd, nil
	}
	// Collapse concurrent misses for one reference into a single compilation;
	// otherwise a cold cache under load compiles once per in-flight record.
	return d.flight.do(ref, func() (protoreflect.FileDescriptor, error) {
		if fd, ok := d.files.get(ref); ok {
			return fd, nil
		}
		rs, err := d.load(ctx, w, s)
		if err != nil {
			return nil, err
		}
		if rs.Schema.Type != sr.TypeProtobuf {
			return nil, fmt.Errorf("schema %s has type %s, not protobuf", ref, rs.Schema.Type)
		}
		fd, err := parseSchema(ctx, rs.Schema.Schema, rs.Deps, d.imports)
		if err != nil {
			return nil, err
		}
		d.files.add(ref, fd)
		return fd, nil
	})
}

// load resolves the schema behind w, by GUID when the reference travelled in a
// record header, otherwise by numeric id.
func (d *decoder) load(ctx context.Context, w sr.WirePayload, s sr.SchemaLoader) (sr.ResolvedSchema, error) {
	if w.GUID != "" {
		return s.LoadByGUID(ctx, w.GUID)
	}
	return s.Load(ctx, w.ID)
}
