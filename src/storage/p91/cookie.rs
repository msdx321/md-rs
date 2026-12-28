//! Browser clearance credentials for 91Porn, separate from account cookies.
use crate::storage::Database;
use crate::storage::cookie::Table;

pub use crate::storage::cookie::Cookie;

pub async fn load(
    database: &Database,
    site: &str,
    configured_cookie: &str,
    configured_user_agent: &str,
) -> anyhow::Result<Option<Cookie>> {
    crate::storage::cookie::load(
        database,
        Table::P91,
        site,
        configured_cookie,
        configured_user_agent,
    )
    .await
}

pub async fn save(
    database: &Database,
    site: &str,
    configured_cookie: &str,
    configured_user_agent: &str,
    cookie: &Cookie,
) -> anyhow::Result<()> {
    crate::storage::cookie::save(
        database,
        Table::P91,
        site,
        configured_cookie,
        configured_user_agent,
        cookie,
    )
    .await
}
