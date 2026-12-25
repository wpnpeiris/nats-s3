package client

import (
	"bytes"
	"context"
	"crypto/sha256"
	"fmt"
	"hash"
	"io"
	"time"

	"github.com/nats-io/nats.go/jetstream"
)

const (
	// objectChunkTimeout limits the wait for a single chunk, not the whole read.
	objectChunkTimeout = 5 * time.Second

	// objectChunkPrefetch bounds how many chunks are buffered per open reader.
	objectChunkPrefetch = 32
)

// objectReader streams an object's chunks in order. ObjectStore.Get is not used
// because it applies one deadline to the whole read, and a read blocked on a
// chunk that was purged by an overwrite cannot be interrupted before it.
type objectReader struct {
	ctx      context.Context
	js       jetstream.JetStream
	stream   string
	info     *jetstream.ObjectInfo
	consumer jetstream.Consumer
	messages jetstream.MessagesContext
	digest   hash.Hash
	chunk    []byte // received but not yet returned by Read
	received uint64
	err      error
}

// newObjectReader opens a reader for the object described by info. The first
// chunk is fetched eagerly so that an unreadable object is reported here.
func newObjectReader(ctx context.Context, js jetstream.JetStream, info *jetstream.ObjectInfo) (*objectReader, error) {
	r := &objectReader{
		ctx:    ctx,
		js:     js,
		stream: "OBJ_" + info.Bucket,
		info:   info,
		digest: sha256.New(),
	}
	if info.Size == 0 {
		return r, nil
	}

	var err error
	r.consumer, err = js.OrderedConsumer(ctx, r.stream, jetstream.OrderedConsumerConfig{
		FilterSubjects:   []string{fmt.Sprintf("$O.%s.C.%s", info.Bucket, info.NUID)},
		MaxResetAttempts: 1,
	})
	if err != nil {
		return nil, err
	}
	r.messages, err = r.consumer.Messages(jetstream.PullMaxMessages(objectChunkPrefetch))
	if err != nil {
		return nil, err
	}
	if err := r.nextChunk(); err != nil {
		_ = r.Close()
		return nil, err
	}
	return r, nil
}

// Read implements io.Reader. The last chunk is only returned once the digest of
// the whole object has been verified.
func (r *objectReader) Read(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	for len(r.chunk) == 0 {
		if r.err != nil {
			return 0, r.err
		}
		if r.received == r.info.Size {
			return 0, io.EOF
		}
		if r.err = r.nextChunk(); r.err != nil {
			return 0, r.err
		}
	}
	n := copy(p, r.chunk)
	r.chunk = r.chunk[n:]
	return n, nil
}

// Close stops the delivery of chunks and removes the consumer.
func (r *objectReader) Close() error {
	if r.messages == nil {
		return nil
	}
	r.messages.Stop()
	r.messages = nil
	r.chunk, r.err = nil, io.ErrClosedPipe

	name := r.consumer.CachedInfo().Name
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), objectChunkTimeout)
		defer cancel()
		_ = r.js.DeleteConsumer(ctx, r.stream, name)
	}()
	return nil
}

func (r *objectReader) nextChunk() error {
	ctx, cancel := context.WithTimeout(r.ctx, objectChunkTimeout)
	defer cancel()

	msg, err := r.messages.Next(jetstream.NextContext(ctx))
	if err != nil {
		return fmt.Errorf("reading object chunk at offset %d: %w", r.received, err)
	}
	chunk := msg.Data()
	r.digest.Write(chunk)
	r.received += uint64(len(chunk))

	if r.received >= r.info.Size {
		want, err := jetstream.DecodeObjectDigest(r.info.Digest)
		if err != nil {
			return err
		}
		if r.received > r.info.Size || !bytes.Equal(r.digest.Sum(nil), want) {
			return jetstream.ErrDigestMismatch
		}
	}
	r.chunk = chunk
	return nil
}
