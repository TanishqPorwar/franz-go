package srproto

import (
	"time"

	"google.golang.org/protobuf/reflect/protoregistry"

	"github.com/twmb/franz-go/pkg/sr"
)

// Part is whether a subject names a record key or value.
type Part = sr.Part

// Strategy selects how a Kafka topic maps to a schema registry subject.
type Strategy = sr.Strategy

const (
	// PartValue derives subjects for record values.
	PartValue = sr.PartValue
	// PartKey derives subjects for record keys.
	PartKey = sr.PartKey

	// TopicName uses "{topic}-value" or "{topic}-key".
	TopicName = sr.TopicName
	// RecordName uses the fully qualified protobuf message name.
	RecordName = sr.RecordName
	// TopicRecordName uses "{topic}-{recordName}".
	TopicRecordName = sr.TopicRecordName
)

// Opt configures a Serializer or Deserializer.
type Opt interface {
	apply(*cfg)
}

type cfg struct {
	serdeOpts          []sr.ResolverOpt
	keepCodegenOptions bool
	imports            map[string]string
	types              *protoregistry.Types
	verifyDecode       bool
	dynamicFallback    bool
}

func newCfg(opts []Opt) cfg {
	var c cfg
	for _, o := range opts {
		o.apply(&c)
	}
	return c
}

type opt struct{ fn func(*cfg) }

func (o opt) apply(c *cfg) { o.fn(c) }

func fromSerde(o sr.ResolverOpt) Opt {
	return opt{func(c *cfg) { c.serdeOpts = append(c.serdeOpts, o) }}
}

// AutoRegister sets whether schemas are registered on encode. The default is
// true; when false, schemas are looked up and encoding fails if the schema is
// not already registered.
func AutoRegister(v bool) Opt { return fromSerde(sr.AutoRegister(v)) }

// UseSchemaID pins encode to an existing schema id. Schema text is neither
// derived nor sent to the registry. The message is validated against the
// pinned schema once, so a mismatched id fails rather than producing records
// no consumer can decode.
func UseSchemaID(id int) Opt { return fromSerde(sr.UseSchemaID(id)) }

// UseLatestVersion encodes against the latest registered version of the
// subject rather than deriving and registering schema text. As with
// UseSchemaID, the message is validated against the resolved schema.
func UseLatestVersion(v bool) Opt { return fromSerde(sr.UseLatestVersion(v)) }

// UseVersion encodes against a specific registered version of the subject,
// resolved to an id once per subject. This pins a producer to "subject at
// version N", as kcl does.
func UseVersion(version int) Opt { return fromSerde(sr.UseVersion(version)) }

// LatestCacheTTL sets how long a latest-schema lookup is reused.
// Zero disables the cache. The default is 5 minutes.
func LatestCacheTTL(d time.Duration) Opt { return fromSerde(sr.LatestCacheTTL(d)) }

// Normalize enables registry schema normalization on register and lookup.
func Normalize(v bool) Opt { return fromSerde(sr.NormalizeSchemas(v)) }

// SubjectPart selects whether subjects are derived for record keys or values.
// The default is PartValue.
func SubjectPart(p Part) Opt { return fromSerde(sr.SubjectPart(p)) }

// SubjectStrategy sets how subjects are derived from topics. The default is
// TopicName.
func SubjectStrategy(s Strategy) Opt { return fromSerde(sr.SubjectStrategy(s)) }

// ReferenceSubject sets how an imported .proto file is named in the registry.
// Nil, the default, uses the file name.
func ReferenceSubject(fn func(fileName string) string) Opt {
	return fromSerde(sr.ReferenceSubject(fn))
}

// KeepCodegenOptions leaves per-language codegen options (go_package,
// java_package, and the rest) in registered schema text. They are stripped by
// default because they describe code generation rather than the wire format,
// which makes the registered schema depend on which language registered it.
// Set this to match confluent-kafka-go, which does not strip them.
func KeepCodegenOptions() Opt {
	return opt{func(c *cfg) { c.keepCodegenOptions = true }}
}

// Imports supplies .proto source text for imports that are neither registered
// schema references nor linked into this binary, keyed by the path used in the
// import statement.
//
// This is an escape hatch. Normally an import resolves from
// protoregistry.GlobalFiles because its generated Go package is linked in.
func Imports(files map[string]string) Opt {
	return opt{func(c *cfg) {
		if c.imports == nil {
			c.imports = make(map[string]string, len(files))
		}
		for k, v := range files {
			c.imports[k] = v
		}
	}}
}

// MessageTypes sets an additional registry that DecodeNew resolves concrete Go
// types from, consulted before protoregistry.GlobalTypes.
func MessageTypes(types *protoregistry.Types) Opt {
	return opt{func(c *cfg) { c.types = types }}
}

// VerifyDecode makes Decode check that the schema id and message indexes in
// the record header actually describe the message being decoded into, instead
// of unmarshaling blindly.
//
// Decode is otherwise the one path that needs no registry interaction at all,
// so this trades that for catching a producer that mislabeled its records. It
// costs one schema resolution per unseen id, cached thereafter.
func VerifyDecode() Opt {
	return opt{func(c *cfg) { c.verifyDecode = true }}
}

// DynamicFallback makes DecodeNew decode a message whose generated Go type is
// not registered (neither via MessageTypes/RegisterMessage nor in
// protoregistry.GlobalTypes) into a dynamic message built from the registered
// schema, rather than failing. The result is a *dynamicpb.Message, which
// marshals to JSON with protojson. This is what a dynamic consumer uses to read
// any schema id without compiling its type in.
func DynamicFallback() Opt {
	return opt{func(c *cfg) { c.dynamicFallback = true }}
}
