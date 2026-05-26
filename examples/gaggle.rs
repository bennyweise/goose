//! Minimal load test intended for Gaggle smoke testing.

use goose::prelude::*;

#[tokio::main]
async fn main() -> Result<(), GooseError> {
    GooseAttack::initialize()?
        .register_scenario(scenario!("GaggleSmoke").register_transaction(transaction!(load_index)))
        .execute()
        .await?;

    Ok(())
}

async fn load_index(user: &mut GooseUser) -> TransactionResult {
    let _goose = user.get("/").await?;

    Ok(())
}
