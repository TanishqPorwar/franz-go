// This example demonstrates using the franz-go schema registry protobuf serde
// with automatic schema registration and Confluent wire-format encoding.
//
// By default the schema id is framed inline in front of the payload. With
// -header the id is carried in the __value_schema_id record header as a GUID
// instead (the newer Confluent form), and the record value is the bare
// message; the consumer handles both framings.
package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"strings"
	"time"

	"schema_registry_protobuf/pb"

	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/sr"
	"github.com/twmb/franz-go/plugin/srproto"
)

//go:generate protoc --go_out=. --go_opt=module=schema_registry_protobuf -I proto proto/widget.proto

var (
	seedBrokers = flag.String("brokers", "localhost:9092", "comma delimited list of seed brokers")
	topic       = flag.String("topic", "test", "topic to produce to and consume from")
	registry    = flag.String("registry", "localhost:8081", "schema registry port to talk to")
	headerForm  = flag.Bool("header", false, "carry the schema id in the __value_schema_id record header (GUID form) instead of inline")
)

// valueSchemaIDHeader is the record header Confluent uses to carry the value's
// schema id (GUID form) instead of framing it inline in the payload.
const valueSchemaIDHeader = "__value_schema_id"

func die(msg string, args ...any) {
	fmt.Fprintf(os.Stderr, msg+"\n", args...)
	os.Exit(1)
}

func maybeDie(err error, msg string, args ...any) {
	if err != nil {
		die(msg, args...)
	}
}

func main() {
	flag.Parse()
	ctx := context.Background()

	rcl, err := sr.NewClient(sr.URLs(*registry))
	maybeDie(err, "unable to create schema registry client: %v", err)

	ser, err := srproto.NewSerializer(rcl)
	maybeDie(err, "unable to create protobuf serializer: %v", err)
	deser, err := srproto.NewDeserializer(rcl)
	maybeDie(err, "unable to create protobuf deserializer: %v", err)
	err = deser.RegisterMessage(&pb.Widget{})
	maybeDie(err, "unable to register widget message: %v", err)

	cl, err := kgo.NewClient(
		kgo.SeedBrokers(strings.Split(*seedBrokers, ",")...),
		kgo.DefaultProduceTopic(*topic),
		kgo.ConsumeTopics(*topic),
	)
	maybeDie(err, "unable to init kgo client: %v", err)

	for {
		msg := &pb.Widget{Name: fmt.Sprintf("hello-%d", time.Now().Unix())}

		var rec kgo.Record
		if *headerForm {
			// GUID form: the schema id travels in the __value_schema_id record
			// header and the value is the bare encoded message.
			ref, payload, err := ser.EncodeHeader(ctx, *topic, msg)
			maybeDie(err, "unable to encode (header form): %v", err)
			rec.Value = payload
			rec.Headers = []kgo.RecordHeader{{Key: valueSchemaIDHeader, Value: ref}}
		} else {
			// Inline form: the schema id is framed in front of the payload.
			value, err := ser.Encode(ctx, *topic, msg)
			maybeDie(err, "unable to encode: %v", err)
			rec.Value = value
		}

		cl.Produce(
			ctx,
			&rec,
			func(r *kgo.Record, err error) {
				maybeDie(err, "unable to produce: %v", err)
				fmt.Printf("Produced widget record, value bytes: %x\n", r.Value)
			},
		)

		fs := cl.PollFetches(ctx)
		fs.EachRecord(func(r *kgo.Record) {
			var w pb.Widget
			var err error
			// Decode whichever framing the record uses: a __value_schema_id
			// header means the GUID form, otherwise the id is inline.
			if ref := schemaIDHeader(r); ref != nil {
				err = deser.DecodeHeader(ctx, ref, r.Value, &w)
			} else {
				err = deser.Decode(ctx, r.Value, &w)
			}
			maybeDie(err, "unable to decode record value: %v", err)
			fmt.Printf("Consumed widget: %+v, sleeping 1s\n", &w)
		})
		time.Sleep(time.Second)
	}
}

// schemaIDHeader returns the __value_schema_id record header value, or nil if
// the record frames its schema id inline.
func schemaIDHeader(r *kgo.Record) []byte {
	for _, h := range r.Headers {
		if h.Key == valueSchemaIDHeader {
			return h.Value
		}
	}
	return nil
}
