use laravel::db::AnyTransaction;

pub async fn migrate(tx: &mut AnyTransaction<'_>) -> laravel::Result<()> {
    tx.query("SELECT * FROM a_table_that_does_not_exist").select().await?;
    Ok(())
}
