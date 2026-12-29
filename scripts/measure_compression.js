// Compression report: how much smaller stored replays are than the original
// strings bonk.io sends, measured on a random sample.
//
//   node scripts/measure_compression.js [sampleSize]      (default 2000)
//
// On the ReplayFetcher service DATABASE_URL is already set. Anywhere else,
// set it to the Replay DB public URL first.
//
// Read-only: one READ ONLY transaction, and no requests to bonk.io.
//
// Only the gzip'd PSON is stored, so each original string is rebuilt from it:
//   gunzip -> base64 -> LZString (URI-encoded) -> case flip (same length)
// Every rebuilt string is decoded with the scraper's own decoder and must give
// back exactly the same bytes, or it counts as a failure.

import pg from "pg";
import LZString from "lz-string";
import { decodeReplayData, decompressFromStorage } from "../src/codec.js";

const n = Number(process.argv[2] ?? 2000);
if (!Number.isInteger(n) || n < 1) throw new Error("sampleSize must be a positive whole number");
if (!process.env.DATABASE_URL) throw new Error("Set DATABASE_URL first");

const flip = (s) =>
    [...s.slice(0, 101)].map((c) => (c === c.toLowerCase() ? c.toUpperCase() : c.toLowerCase())).join("") + s.slice(101);
const rebuildOriginal = (pson) => flip(LZString.compressToEncodedURIComponent(pson.toString("base64")));

const client = new pg.Client({ connectionString: process.env.DATABASE_URL });
await client.connect();
const results = [];
let failures = 0;
try {
    await client.query("BEGIN TRANSACTION READ ONLY");
    let keys = [];
    for (const pct of [1, 10, 100]) {
        ({ rows: keys } = await client.query(
            `SELECT cycle, id FROM (SELECT cycle, id FROM replays TABLESAMPLE SYSTEM (${pct})) t ORDER BY random() LIMIT $1`, [n]));
        if (keys.length >= n) break;
    }
    for (let i = 0; i < keys.length; i += 100) {
        const batch = keys.slice(i, i + 100);
        const { rows } = await client.query(
            `SELECT r.cycle, r.id, r.replaydata FROM replays r
             JOIN unnest($1::text[], $2::text[]) k(c, i) ON r.cycle::text = k.c AND r.id = k.i::bigint`,
            [batch.map((k) => String(k.cycle)), batch.map((k) => String(k.id))]);
        for (const row of rows) {
            try {
                const pson = await decompressFromStorage(row.replaydata);
                const original = rebuildOriginal(pson);
                if (!decodeReplayData(original).rawBuffer.equals(pson)) throw new Error("bytes differ");
                results.push({ original: Buffer.byteLength(original), stored: row.replaydata.length });
            } catch (err) {
                failures++;
                console.error(`cycle ${row.cycle} replay ${row.id}: ${err.message}`);
            }
        }
    }
    await client.query("ROLLBACK");
} finally {
    await client.end();
}

if (!results.length) throw new Error("No replays measured");
const sum = (k) => results.reduce((t, r) => t + r[k], 0);
const saved = results.map((r) => 1 - r.stored / r.original).sort((a, b) => a - b);
const q = (p) => saved[Math.round(p * (saved.length - 1))];
const pct = (x) => `${(x * 100).toFixed(1)}%`;
console.log(`Replays measured:       ${results.length} (${failures} failed the lossless check)`);
console.log(`Total original size:    ${(sum("original") / 1e6).toFixed(2)} MB`);
console.log(`Total stored size:      ${(sum("stored") / 1e6).toFixed(2)} MB`);
console.log(`Overall reduction:      ${pct(1 - sum("stored") / sum("original"))}   <- use this one`);
console.log(`Median per replay:      ${pct(q(0.5))}`);
console.log(`Middle 80% of replays:  ${pct(q(0.1))} to ${pct(q(0.9))}`);
