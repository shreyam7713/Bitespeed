// src/server.ts
import express from "express";
import dotenv from "dotenv";
import mysql from "mysql2/promise";

dotenv.config();

const PORT = Number(process.env.PORT ?? 3007);
const DB_HOST = process.env.DB_HOST ?? "127.0.0.1";
const DB_PORT = Number(process.env.DB_PORT ?? 3307);
const DB_USER = process.env.DB_USER ?? "root";
const DB_PASSWORD = process.env.DB_PASSWORD ?? "";
const DB_NAME = process.env.DB_NAME ?? "bitespeed";

const app = express();
app.use(express.json());

const pool = mysql.createPool({
  host: DB_HOST,
  port: DB_PORT,
  user: DB_USER,
  password: DB_PASSWORD,
  database: DB_NAME,
  waitForConnections: true,
  connectionLimit: 10,
});

// Simple health check
app.get("/test", (_req, res) => {
  res.json({ ok: true, dbHost: DB_HOST, dbPort: DB_PORT });
});

/**
 * Helper: build placeholders for IN queries
 */
function placeholders(n: number) {
  return new Array(n).fill("?").join(",");
}

/**
 * /identify endpoint - full reconciliation logic
 */
app.post("/identify", async (req, res) => {
  const rawEmail = req.body?.email ?? null;
  const rawPhone = req.body?.phoneNumber ?? null;
  // normalize phone to string if present
  const inputEmail: string | null = rawEmail ? String(rawEmail).trim() : null;
  const inputPhone: string | null = rawPhone ? String(rawPhone).trim() : null;

  if (!inputEmail && !inputPhone) {
    return res.status(400).json({ error: "email or phoneNumber required" });
  }

  let conn;
  try {
    conn = await pool.getConnection();
    await conn.beginTransaction();

    // Iteratively discover all connected contacts (transitive closure)
    const foundById: Map<number, any> = new Map();
    const emailsSet: Set<string> = new Set();
    const phonesSet: Set<string> = new Set();

    if (inputEmail) emailsSet.add(inputEmail);
    if (inputPhone) phonesSet.add(inputPhone);

    let keepSearching = true;
    while (keepSearching) {
      keepSearching = false;

      const whereClauses: string[] = [];
      const params: any[] = [];

      if (emailsSet.size > 0) {
        whereClauses.push(`(email IS NOT NULL AND email IN (${placeholders(emailsSet.size)}))`);
        params.push(...Array.from(emailsSet));
      }
      if (phonesSet.size > 0) {
        whereClauses.push(`(phoneNumber IS NOT NULL AND phoneNumber IN (${placeholders(phonesSet.size)}))`);
        params.push(...Array.from(phonesSet));
      }
      // Also include any linkedId / id matches we already know (helps pick up rows with only linkedId reference)
      if (foundById.size > 0) {
        const ids = Array.from(foundById.keys());
        whereClauses.push(`(id IN (${placeholders(ids.length)}) OR linkedId IN (${placeholders(ids.length)}))`);
        params.push(...ids, ...ids);
      }

      if (whereClauses.length === 0) break;

      const sql = `SELECT id, phoneNumber, email, linkedId, linkPrecedence, createdAt, updatedAt, deletedAt
                   FROM Contact
                   WHERE ${whereClauses.join(" OR ")}`;

      const [rows]: any = await conn.query(sql, params);

      for (const r of rows) {
        if (!foundById.has(r.id)) {
          foundById.set(r.id, r);
          let added = false;
          if (r.email) {
            if (!emailsSet.has(r.email)) {
              emailsSet.add(r.email);
              added = true;
            }
          }
          if (r.phoneNumber) {
            if (!phonesSet.has(r.phoneNumber)) {
              phonesSet.add(r.phoneNumber);
              added = true;
            }
          }
          if (added) keepSearching = true;
        }
      }
    } // end discovery loop

    // If nothing found -> create a new primary contact and return it
    if (foundById.size === 0) {
      const insertSql = `INSERT INTO Contact (email, phoneNumber, linkPrecedence, linkedId) VALUES (?, ?, 'primary', NULL)`;
      const [insertResult]: any = await conn.query(insertSql, [inputEmail, inputPhone]);
      const newId = insertResult.insertId;

      await conn.commit();

      return res.json({
        contact: {
          primaryContatctId: newId,
          emails: inputEmail ? [inputEmail] : [],
          phoneNumbers: inputPhone ? [inputPhone] : [],
          secondaryContactIds: [],
        },
      });
    }

    // We have existing contacts discovered
    const contacts = Array.from(foundById.values());

    // Choose primary contact as the one with the earliest createdAt (oldest)
    contacts.sort((a, b) => new Date(a.createdAt).getTime() - new Date(b.createdAt).getTime());
    const primary = contacts[0];
    const primaryId: number = Number(primary.id);

    // If there are other primary contacts (linkPrecedence='primary') that are NOT the chosen primary,
    // they must become secondary and point to primaryId.
    const toUpdate: { id: number; setSecondary: boolean }[] = [];

    for (const c of contacts) {
      const cid = Number(c.id);
      if (cid === primaryId) continue;
      // mark as secondary (if not already or linkedId different)
      const needsUpdate =
        c.linkPrecedence !== "secondary" || Number(c.linkedId) !== primaryId;
      if (needsUpdate) toUpdate.push({ id: cid, setSecondary: true });
    }

    // Also ensure the chosen primary has linkPrecedence='primary' and linkedId IS NULL
    const primaryNeedsFix =
      primary.linkPrecedence !== "primary" || primary.linkedId !== null;

    if (primaryNeedsFix) {
      await conn.query(`UPDATE Contact SET linkPrecedence = 'primary', linkedId = NULL, updatedAt = NOW() WHERE id = ?`, [primaryId]);
    }

    // Perform updates for secondaries
    for (const u of toUpdate) {
      await conn.query(
        `UPDATE Contact SET linkPrecedence = 'secondary', linkedId = ?, updatedAt = NOW() WHERE id = ?`,
        [primaryId, u.id]
      );
    }

    // Refresh the contacts list after updates (include newly updated rows)
    const allIds = contacts.map((c: any) => c.id);
    // we'll also include any rows that pointed to those ids (in case)
    const refreshSql = `SELECT id, phoneNumber, email, linkedId, linkPrecedence, createdAt, updatedAt, deletedAt
                        FROM Contact
                        WHERE id IN (${placeholders(allIds.length)}) OR linkedId IN (${placeholders(allIds.length)})`;
    const [refRows]: any = await conn.query(refreshSql, [...allIds, ...allIds]);
    // Build final unique sets from refRows
    const finalEmails: string[] = [];
    const finalPhones: string[] = [];
    const secondaryIds: number[] = [];
    let sawPrimaryEmail = false;
    let sawPrimaryPhone = false;

    // ensure primary's email/phone are first in arrays if present
    if (primary.email) {
      finalEmails.push(primary.email);
      sawPrimaryEmail = true;
    }
    if (primary.phoneNumber) {
      finalPhones.push(primary.phoneNumber);
      sawPrimaryPhone = true;
    }

    // Collect unique others
    const emailSeen = new Set(finalEmails);
    const phoneSeen = new Set(finalPhones);

    for (const r of refRows) {
      const idNum = Number(r.id);
      if (idNum === primaryId) continue;
      // Secondary ids (those whose linkedId === primaryId OR linkPrecedence === 'secondary')
      const isSecondary = Number(r.linkedId) === primaryId || r.linkPrecedence === "secondary";
      if (isSecondary) secondaryIds.push(idNum);

      if (r.email && !emailSeen.has(r.email)) {
        emailSeen.add(r.email);
        finalEmails.push(r.email);
      }
      if (r.phoneNumber && !phoneSeen.has(r.phoneNumber)) {
        phoneSeen.add(r.phoneNumber);
        finalPhones.push(r.phoneNumber);
      }
    }

    // Additional rule: create a new secondary when request contains new info
    // If input email/phone exist but are not present among known emails/phones, create a secondary linked to primary
    const knownEmails = new Set(refRows.filter((r: any) => r.email).map((r: any) => r.email));
    const knownPhones = new Set(refRows.filter((r: any) => r.phoneNumber).map((r: any) => r.phoneNumber));

    let createdSecondaryId: number | null = null;
    const needToCreate =
      (inputEmail && !knownEmails.has(inputEmail)) ||
      (inputPhone && !knownPhones.has(inputPhone));

    if (needToCreate) {
      const insertSql = `INSERT INTO Contact (email, phoneNumber, linkPrecedence, linkedId) VALUES (?, ?, 'secondary', ?)`;
      const [insResult]: any = await conn.query(insertSql, [inputEmail, inputPhone, primaryId]);
      createdSecondaryId = insResult.insertId;
      if(createdSecondaryId){
      secondaryIds.push(createdSecondaryId);
      }
      if (inputEmail && !emailSeen.has(inputEmail)) finalEmails.push(inputEmail);
      if (inputPhone && !phoneSeen.has(inputPhone)) finalPhones.push(inputPhone);
    }

    await conn.commit();

    // Prepare response: primary first in arrays (already ensured)
    return res.json({
      contact: {
        primaryContatctId: primaryId,
        emails: finalEmails,
        phoneNumbers: finalPhones,
        secondaryContactIds: secondaryIds,
      },
    });
  } catch (err) {
    if (conn) await conn.rollback();
    console.error("ERROR /identify:", err);
    return res.status(500).json({ error: "Internal Server Error" });
  } finally {
    if (conn) conn.release();
  }
});

app.listen(PORT, () => {
  console.log(`Server listening at http://localhost:${PORT}`);
});