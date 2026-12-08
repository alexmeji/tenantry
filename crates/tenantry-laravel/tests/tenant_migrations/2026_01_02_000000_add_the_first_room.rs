use laravel::db;
use laravel::db::AnyTransaction;

/// Runs on the default connection, which must be the tenant's.
pub async fn migrate(_tx: &mut AnyTransaction<'_>) -> laravel::Result<()> {
    db::query!("INSERT INTO rooms (name) VALUES ('first')")
        .insert()
        .await?;
    Ok(())
}
