use super::{AppData, ChatData};
use crate::storage::Database;

pub async fn load(db: &Database) -> anyhow::Result<AppData> {
    let conn = db.connection().await;
    let mut data = AppData::default();
    let mut rows = conn
        .query("SELECT file_id,downloaded_at FROM telegram_files", ())
        .await?;
    while let Some(row) = rows.next().await? {
        data.downloaded_file_ids
            .insert(row.get(0)?, u64::try_from(row.get::<i64>(1)?)?);
    }
    let mut rows = conn
        .query(
            "SELECT chat_id,last_read_message_id FROM telegram_chats",
            (),
        )
        .await?;
    while let Some(row) = rows.next().await? {
        let chat = ChatData {
            chat_id: row.get(0)?,
            last_read_message_id: row.get(1)?,
            ids_to_retry: Vec::new(),
        };
        data.chat.insert(chat.chat_id.clone(), chat);
    }
    let mut retries = conn
        .query("SELECT chat_id,message_id FROM telegram_retries", ())
        .await?;
    while let Some(row) = retries.next().await? {
        if let Some(chat) = data.chat.get_mut(row.get_str(0)?) {
            chat.ids_to_retry.push(row.get(1)?);
        }
    }
    Ok(data)
}

/// Replace each supplied chat's cursor and retry set together, leaving other chats intact.
pub async fn save<'a>(
    db: &Database,
    chats: impl IntoIterator<Item = &'a ChatData>,
) -> anyhow::Result<()> {
    let tx = db.transaction().await?;
    let clear_retries = tx
        .prepare("DELETE FROM telegram_retries WHERE chat_id=?")
        .await?;
    let upsert_chat = tx.prepare("INSERT INTO telegram_chats(chat_id,last_read_message_id) VALUES (?,?) ON CONFLICT(chat_id) DO UPDATE SET last_read_message_id=excluded.last_read_message_id").await?;
    let insert_retry = tx
        .prepare("INSERT INTO telegram_retries(chat_id,message_id) VALUES (?,?)")
        .await?;
    // Local libsql statements must be reset before binding the next row.
    for chat in chats {
        upsert_chat.reset();
        upsert_chat
            .execute((chat.chat_id.as_str(), chat.last_read_message_id))
            .await?;
        clear_retries.reset();
        clear_retries.execute([chat.chat_id.as_str()]).await?;
        for id in &chat.ids_to_retry {
            insert_retry.reset();
            insert_retry.execute((chat.chat_id.as_str(), *id)).await?;
        }
    }
    tx.commit().await?;
    Ok(())
}

/// Record one completed file ID, removing the entry it evicted from the cache.
pub async fn record_file_id(
    db: &Database,
    id: &str,
    downloaded_at: u64,
    evicted: Option<&str>,
) -> anyhow::Result<()> {
    let tx = db.transaction().await?;
    if let Some(evicted) = evicted {
        tx.execute("DELETE FROM telegram_files WHERE file_id=?", [evicted])
            .await?;
    }
    tx.execute(
        "INSERT INTO telegram_files(file_id,downloaded_at) VALUES (?,?) ON CONFLICT(file_id) DO UPDATE SET downloaded_at=excluded.downloaded_at",
        (id, i64::try_from(downloaded_at)?),
    )
    .await?;
    tx.commit().await?;
    Ok(())
}
