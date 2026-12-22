package client

import (
	"bytes"
	"context"
	"errors"
	"io"
	"testing"
	"time"

	"github.com/nats-io/nats.go/jetstream"
)

// putTestObject stores size bytes under bucket/key, creating the bucket if needed.
func putTestObject(t *testing.T, oc *NatsObjectClient, bucket, key string, size int) []byte {
	t.Helper()
	ctx := context.Background()
	if _, err := oc.CreateBucket(ctx, bucket); err != nil && !errors.Is(err, ErrBucketAlreadyExists) {
		t.Fatalf("failed to create bucket: %v", err)
	}
	data := bytes.Repeat([]byte("0123456789abcdef"), size/16)
	if _, err := oc.PutObjectStream(ctx, bucket, key, "", nil, bytes.NewReader(data)); err != nil {
		t.Fatalf("failed to put object: %v", err)
	}
	return data
}

// A download may take longer than the JetStream default timeout as long as
// every single chunk arrives in time.
func TestObjectReader_SlowConsumer(t *testing.T) {
	t.Parallel()
	oc, cleanup := setupTestClient(t)
	defer cleanup()
	want := putTestObject(t, oc, "slow", "object", 8<<20)

	_, reader, err := oc.GetObject(context.Background(), "slow", "object")
	if err != nil {
		t.Fatalf("GetObject() error = %v", err)
	}
	defer reader.Close()

	got := make([]byte, 1<<20)
	if _, err := io.ReadFull(reader, got); err != nil {
		t.Fatalf("reading start of object: %v", err)
	}
	time.Sleep(objectChunkTimeout + time.Second)
	rest, err := io.ReadAll(reader)
	if err != nil {
		t.Fatalf("reading rest of object: %v", err)
	}
	if !bytes.Equal(append(got, rest...), want) {
		t.Errorf("object content mismatch")
	}
}

// An overwrite or delete purges the chunks that are being read. The reader must
// report that instead of blocking or ending as if the object was complete.
func TestObjectReader_ObjectReplacedWhileReading(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name   string
		change func(t *testing.T, oc *NatsObjectClient, bucket string)
	}{
		{"overwrite", func(t *testing.T, oc *NatsObjectClient, bucket string) {
			putTestObject(t, oc, bucket, "object", 1<<20)
		}},
		{"delete", func(t *testing.T, oc *NatsObjectClient, bucket string) {
			if err := oc.DeleteObject(context.Background(), bucket, "object"); err != nil {
				t.Fatalf("DeleteObject() error = %v", err)
			}
		}},
		{"delete bucket", func(t *testing.T, oc *NatsObjectClient, bucket string) {
			if err := oc.DeleteBucket(context.Background(), bucket); err != nil {
				t.Fatalf("DeleteBucket() error = %v", err)
			}
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			oc, cleanup := setupTestClient(t)
			defer cleanup()
			want := putTestObject(t, oc, "replaced", "object", 16<<20)

			_, reader, err := oc.GetObject(context.Background(), "replaced", "object")
			if err != nil {
				t.Fatalf("GetObject() error = %v", err)
			}
			defer reader.Close()
			tt.change(t, oc, "replaced")

			type result struct {
				data []byte
				err  error
			}
			done := make(chan result, 1)
			go func() {
				data, err := io.ReadAll(reader)
				done <- result{data, err}
			}()
			select {
			case res := <-done:
				if res.err == nil {
					t.Errorf("expected an error, read %d of %d bytes", len(res.data), len(want))
				}
				if !bytes.HasPrefix(want, res.data) {
					t.Errorf("reader returned data of another version")
				}
			case <-time.After(4 * objectChunkTimeout):
				t.Fatal("reader is blocked")
			}
		})
	}
}

// The last chunk must be held back when the content does not match its digest,
// otherwise the caller has already passed on a complete but corrupt object.
func TestObjectReader_DigestMismatch(t *testing.T) {
	oc, cleanup := setupTestClient(t)
	defer cleanup()
	putTestObject(t, oc, "corrupt", "object", 1<<20)
	ctx := context.Background()

	info, err := oc.GetObjectInfo(ctx, "corrupt", "object")
	if err != nil {
		t.Fatalf("GetObjectInfo() error = %v", err)
	}
	other, err := oc.PutObjectStream(ctx, "corrupt", "other", "", nil, bytes.NewReader([]byte("other")))
	if err != nil {
		t.Fatalf("failed to put object: %v", err)
	}
	info.Digest = other.Digest

	reader, err := newObjectReader(ctx, oc.js, info)
	if err != nil {
		t.Fatalf("newObjectReader() error = %v", err)
	}
	defer reader.Close()
	data, err := io.ReadAll(reader)
	if !errors.Is(err, jetstream.ErrDigestMismatch) {
		t.Errorf("expected ErrDigestMismatch, got %v", err)
	}
	if uint64(len(data)) >= info.Size {
		t.Errorf("reader returned the complete corrupt object")
	}
}

func TestObjectReader_ContextCancelled(t *testing.T) {
	oc, cleanup := setupTestClient(t)
	defer cleanup()
	putTestObject(t, oc, "cancelled", "object", 16<<20)

	ctx, cancel := context.WithCancel(context.Background())
	_, reader, err := oc.GetObject(ctx, "cancelled", "object")
	if err != nil {
		t.Fatalf("GetObject() error = %v", err)
	}
	defer reader.Close()
	cancel()
	if _, err := io.ReadAll(reader); !errors.Is(err, context.Canceled) {
		t.Errorf("expected context.Canceled, got %v", err)
	}
}

func TestObjectReader_CloseRemovesConsumer(t *testing.T) {
	oc, cleanup := setupTestClient(t)
	defer cleanup()
	putTestObject(t, oc, "closed", "object", 16<<20)
	ctx := context.Background()

	_, reader, err := oc.GetObject(ctx, "closed", "object")
	if err != nil {
		t.Fatalf("GetObject() error = %v", err)
	}
	if err := reader.Close(); err != nil {
		t.Fatalf("Close() error = %v", err)
	}
	stream, err := oc.js.Stream(ctx, "OBJ_closed")
	if err != nil {
		t.Fatalf("Stream() error = %v", err)
	}
	for deadline := time.Now().Add(objectChunkTimeout); ; time.Sleep(10 * time.Millisecond) {
		info, err := stream.Info(ctx)
		if err != nil {
			t.Fatalf("Info() error = %v", err)
		}
		if info.State.Consumers == 0 {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("%d consumers left after Close()", info.State.Consumers)
		}
	}
}

func TestNatsObjectClient_GetObject_Link(t *testing.T) {
	oc, cleanup := setupTestClient(t)
	defer cleanup()
	want := putTestObject(t, oc, "linked", "object", 1<<20)
	ctx := context.Background()

	store, err := oc.js.ObjectStore(ctx, "linked")
	if err != nil {
		t.Fatalf("ObjectStore() error = %v", err)
	}
	target, err := store.GetInfo(ctx, "object")
	if err != nil {
		t.Fatalf("GetInfo() error = %v", err)
	}
	if _, err := store.AddLink(ctx, "link", target); err != nil {
		t.Fatalf("AddLink() error = %v", err)
	}

	_, reader, err := oc.GetObject(ctx, "linked", "link")
	if err != nil {
		t.Fatalf("GetObject() error = %v", err)
	}
	defer reader.Close()
	if data, err := io.ReadAll(reader); err != nil || !bytes.Equal(data, want) {
		t.Errorf("read %d bytes, err = %v, want %d bytes", len(data), err, len(want))
	}
}
