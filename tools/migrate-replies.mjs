import { statSync } from 'node:fs';
import { resolve } from 'node:path';
import { DatabaseSync } from 'node:sqlite';
import { pathToFileURL } from 'node:url';

const [legacyProject, databasePath] = process.argv.slice(2);
if (!legacyProject || !databasePath || process.argv.length !== 4) {
  console.error('用法: node tools/migrate-replies.mjs <旧版项目目录> <数据库副本>');
  process.exit(1);
}

const formatter = pathToFileURL(resolve(legacyProject, 'reply-format.mjs'));
const { buildCardReplies } = await import(formatter.href);
const database = resolve(databasePath);
if (!statSync(database, { throwIfNoEntry: false })?.isFile()) {
  console.error(`数据库副本不存在：${database}`);
  process.exit(1);
}
const db = new DatabaseSync(database, { enableDoubleQuotedStringLiterals: false });
try {
  db.exec('PRAGMA secure_delete = ON; BEGIN EXCLUSIVE');
  const columns = db.prepare('PRAGMA table_info(messages)').all();
  if (!columns.some(({ name }) => name === 'sent_reply_parts')) {
    throw new Error('数据库没有旧版分段发送记录。');
  }
  if (!columns.some(({ name }) => name === 'reply_payloads')) {
    db.exec('ALTER TABLE messages ADD COLUMN reply_payloads TEXT');
  }
  const pending = db.prepare(`
    SELECT message_id, reply, sender_open_id, sent_reply_parts FROM messages
    WHERE completed = 0 AND sent_reply_parts > 0 AND reply_payloads IS NULL
  `).all();
  const save = db.prepare('UPDATE messages SET reply_payloads = ? WHERE message_id = ?');
  for (const message of pending) {
    const { message_id: id, reply, sender_open_id: openId, sent_reply_parts: sent } = message;
    if (typeof reply !== 'string') throw new Error(`消息 ${id} 缺少原回复。`);
    const payloads = buildCardReplies(id, reply, openId);
    if (sent > payloads.length) throw new Error(`消息 ${id} 的已发送分段超过卡片总数。`);
    save.run(JSON.stringify(payloads), id);
  }
  db.exec('COMMIT');
  console.log(`已保存 ${pending.length} 条旧版回复的卡片和分段。`);
} catch (error) {
  if (db.isTransaction) db.exec('ROLLBACK');
  console.error(error.message);
  process.exitCode = 1;
} finally {
  db.close();
}
