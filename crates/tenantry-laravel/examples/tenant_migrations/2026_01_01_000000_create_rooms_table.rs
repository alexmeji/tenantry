use laravel::db::AnyTransaction;

pub async fn migrate(tx: &mut AnyTransaction<'_>) -> laravel::Result<()> {
    tx.schema()
        .create("rooms", |table| {
            table.integer("number").primary();
            table.string("kind");
        })
        .await
}
