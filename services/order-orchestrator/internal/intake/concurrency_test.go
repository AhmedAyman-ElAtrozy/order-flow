package intake_test

import (
	"context"
	"errors"
	"sync"
	"testing"

	"github.com/google/uuid"

	"github.com/AhmedAyman-ElAtrozy/order-flow/services/order-orchestrator/internal/intake"
	"github.com/AhmedAyman-ElAtrozy/order-flow/services/order-orchestrator/internal/store"
	"github.com/AhmedAyman-ElAtrozy/order-flow/services/order-orchestrator/internal/store/storetest"
)

func request(customerID, key string, qty int) intake.Request {
	return intake.Request{
		CustomerID:     customerID,
		IdempotencyKey: key,
		CorrelationID:  uuid.NewString(),
		Items: []intake.Item{
			{SKU: "SKU-KEYBOARD-01", Quantity: qty, UnitPriceMinor: 125000},
			{SKU: "SKU-MOUSE-02", Quantity: 1, UnitPriceMinor: 45000},
		},
		Currency: "EGP",
	}
}

// run fires all requests at once (released together by a closed channel)
// and returns the results in input order.
func run(t *testing.T, svc *intake.Service, reqs []intake.Request) ([]store.CreateResult, []error) {
	t.Helper()
	results := make([]store.CreateResult, len(reqs))
	errs := make([]error, len(reqs))
	start := make(chan struct{})
	var wg sync.WaitGroup
	for i, r := range reqs {
		wg.Go(func() {
			<-start
			results[i], errs[i] = svc.CreateOrder(context.Background(), r)
		})
	}
	close(start)
	wg.Wait()
	return results, errs
}

func TestTwentyConcurrentIdenticalRequestsCreateOneOrder(t *testing.T) {
	pool := storetest.Pool(t)
	svc := intake.New(store.New(pool))
	cust := storetest.NewCustomer(t, pool)

	reqs := make([]intake.Request, 20)
	for i := range reqs {
		reqs[i] = request(cust, "same-key", 2) // a new correlation id each, like real retries
	}
	results, errs := run(t, svc, reqs)

	created, replayed := 0, 0
	var orderID string
	for i, err := range errs {
		if err != nil {
			t.Fatalf("request %d: %v", i, err)
		}
		if results[i].Replayed {
			replayed++
		} else {
			created++
		}
		if orderID == "" {
			orderID = results[i].Order.ID
		}
		if results[i].Order.ID != orderID {
			t.Fatalf("request %d got order %s, others got %s", i, results[i].Order.ID, orderID)
		}
	}
	if created != 1 || replayed != 19 {
		t.Fatalf("created=%d replayed=%d, want 1 and 19", created, replayed)
	}
	var n int
	if err := pool.QueryRow(context.Background(), `SELECT count(*) FROM orders WHERE customer_id = $1`, cust).Scan(&n); err != nil {
		t.Fatal(err)
	}
	if n != 1 {
		t.Fatalf("orders in database = %d, want exactly 1", n)
	}
	t.Logf("20 concurrent requests: 1 created, 19 replayed, 1 row in orders (order %s)", orderID)
}

func TestConcurrentSameKeyMixedPayloads(t *testing.T) {
	pool := storetest.Pool(t)
	svc := intake.New(store.New(pool))
	cust := storetest.NewCustomer(t, pool)

	reqs := make([]intake.Request, 20)
	for i := range reqs {
		reqs[i] = request(cust, "mixed-key", 1+i%2) // two different payloads
	}
	results, errs := run(t, svc, reqs)

	var winner string
	created := 0
	for i, err := range errs {
		switch {
		case err == nil:
			if !results[i].Replayed {
				created++
			}
			if winner == "" {
				winner = results[i].Order.ID
			} else if results[i].Order.ID != winner {
				t.Fatalf("two different orders for one key: %s and %s", winner, results[i].Order.ID)
			}
		case errors.Is(err, intake.ErrIdempotencyConflict):
		default:
			t.Fatalf("request %d: %v", i, err)
		}
	}
	if created != 1 {
		t.Fatalf("created = %d, want 1", created)
	}
}
