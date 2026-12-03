# Modular marketplace: one pipeline across generated packages

Two independently generated packages share one checkout transaction:

- `ecommerce_inventory` owns the pipeline, the database handle, the transaction and the statement cache; it writes the order lines.
- `fintech_ledger` queues its account reads, the debit, the credit and the transfer receipt on the same pipeline through `fintech_ledger.WrapPipeline(p.Runtime())`.

```go
err := inventory.PipelineTx(ctx, nil, func(p *ecommerce_inventory.Pipeline) error {
    p.InsertOrderItems(items).AssertRows(int64(len(items)))

    ledger := fintech_ledger.WrapPipeline(p.Runtime())
    buyer := ledger.GetAccount(marketplaceID, buyerID)
    ledger.If(fintech_ledger.GetAccountWhere(buyer).Covers(total), func(ok *fintech_ledger.Pipeline) {
        ok.DebitAccount(total, marketplaceID, buyerID).AssertRows(1)
        // ...
    }).Else(func(no *fintech_ledger.Pipeline) {
        no.Abort(ErrCheckoutRejected)
    })
    return nil
})
```

The view opens no connection or transaction of its own. Its operations keep their generated types and futures, and they run with the owner's database, transaction, cache and execution path, under their own exact cache keys. `checkout.go` checks both accounts before settlement (status, currency, funds, and room for the credit) and aborts the whole pipeline otherwise.

The tests run on SQLite, which takes the sequential path. They cover a successful checkout, a duplicate idempotency key, insufficient funds and seller-balance overflow, and check that no partial order or ledger write survives. The integration suite (`integration/cross_<flavor>_test.go`) runs packages generated independently in one pipeline on the real engines. It counts network turns on the single-round-trip paths.
