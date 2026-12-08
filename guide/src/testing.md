# Testing for leaks

Isolation bugs pass silently: a query that forgot its tenant returns rows, just the wrong ones.
`tenantry-test` checks your own code against a real database:

```rust,ignore
#[tokio::test]
async fn rooms_are_isolated() {
    let harness = IsolationHarness::builder(isolation).migrator(&MIGRATOR).build().await.unwrap();

    harness.assert_isolated(|_| add_room("101"), |_| count_rooms()).await; // A writes, B and C can't see it
    harness.assert_fails_without_tenant(count_rooms).await;               // no tenant, no data
    harness.assert_no_crosstalk(100, |_| async { count_rooms().await.map(drop) }).await;

    harness.cleanup().await.unwrap();
}
```

The harness creates throwaway tenants with your migrations, runs your functions as each of them,
and fails if one tenant's writes are visible to another, if code without a tenant reaches data,
or if concurrent tenants see each other's context. Run it against every strategy you deploy.

See [`examples/isolation_tests.rs`](https://github.com/alexmeji/tenantry/blob/main/examples/isolation_tests.rs).
