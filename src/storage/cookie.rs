//! Persisted browser clearance credentials, one row per provider.
use crate::storage::Database;

#[derive(Clone, Copy)]
pub enum Table {
    Jav,
    P91,
}

impl Table {
    fn name(self) -> &'static str {
        match self {
            Self::Jav => "jav_cookie",
            Self::P91 => "p91_cookie",
        }
    }
}

pub struct Cookie {
    pub value: String,
    pub user_agent: String,
}

pub async fn load(
    database: &Database,
    table: Table,
    site: &str,
    configured_cookie: &str,
    configured_user_agent: &str,
) -> anyhow::Result<Option<Cookie>> {
    let conn = database.connection().await;
    let query = format!(
        "SELECT value,user_agent FROM {} WHERE id=1 AND site=? AND configured_cookie=? AND configured_user_agent=?",
        table.name()
    );
    let mut rows = conn
        .query(&query, (site, configured_cookie, configured_user_agent))
        .await?;
    rows.next()
        .await?
        .map(|row| {
            Ok(Cookie {
                value: row.get(0)?,
                user_agent: row.get(1)?,
            })
        })
        .transpose()
}

pub async fn save(
    database: &Database,
    table: Table,
    site: &str,
    configured_cookie: &str,
    configured_user_agent: &str,
    cookie: &Cookie,
) -> anyhow::Result<()> {
    let query = format!(
        "INSERT INTO {}(id,site,configured_cookie,configured_user_agent,value,user_agent) VALUES (1,?,?,?,?,?) ON CONFLICT(id) DO UPDATE SET site=excluded.site,configured_cookie=excluded.configured_cookie,configured_user_agent=excluded.configured_user_agent,value=excluded.value,user_agent=excluded.user_agent",
        table.name()
    );
    database
        .connection()
        .await
        .execute(
            &query,
            (
                site,
                configured_cookie,
                configured_user_agent,
                cookie.value.as_str(),
                cookie.user_agent.as_str(),
            ),
        )
        .await?;
    Ok(())
}
