package backend_test

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
)

// Upserting an item that does not exist yet delegates to create. Concurrent
// upserts of new items must not each hold a connection while waiting for
// another one, or they exhaust the pool and wait forever.
func TestConcurrentUpsertsOfNewItemsDoNotExhaustPool(t *testing.T) {
	const upserts = 20
	type O struct {
		OID uuid.UUID `json:"o_id"`
		Foo string    `json:"foo"`
	}
	// The deadline turns a pool deadlock into errors instead of a hung test.
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	client := testService.client.WithContext(ctx)
	start := make(chan struct{})
	errs := make(chan error, upserts)
	var wg sync.WaitGroup
	for range upserts {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			id := uuid.New()
			_, err := client.Collection("o").Item(id).Upsert(O{OID: id, Foo: "bar"}, nil)
			errs <- err
		}()
	}
	close(start)
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Error(err)
		}
	}
}
