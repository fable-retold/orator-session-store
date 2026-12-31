/**
 * A stand-in for a pg Pool that keeps one session table in memory, with the same rules as the store's SQL. Each
 * query can be held up, failed or left unanswered, before or after it takes effect, to test what a real database does
 * on a bad day. It also wraps a real Pool, so the same tests run on PostgreSQL.
 */
class TestPool
{
	constructor(pRealPool)
	{
		this.real = pRealPool || null;
		this.exists = false;
		this.rows = new Map();
		// The statements sent, as 'look', 'create', 'read', 'revoked', 'end', 'save', 'import' or 'purge', with the number of sessions in each.
		this.sent = [];
		// The connections taken and not given back.
		this.out = 0;
		this.running = {};
		this.mostAtOnce = {};
		// (pKind, pNumber) => undefined | { Wait: ms, Fail: Error, Never: true, After: true }
		this.trouble = null;
	}

	kind(pText)
	{
		if (pText.indexOf('SELECT to_regclass') === 0) { return 'look'; }
		if (pText.indexOf('CREATE TABLE') === 0) { return 'create'; }
		if (pText.indexOf('SELECT "SessionHash", ') === 0) { return 'read'; }
		if (pText.indexOf('SELECT "SessionHash" ') === 0) { return 'revoked'; }
		if (pText.indexOf('DELETE') === 0) { return 'purge'; }
		if (pText.indexOf('DO NOTHING') > 0) { return 'import'; }
		return (pText.indexOf('"Revoked" = true') > 0) ? 'end' : 'save';
	}

	// A connection from the pool. 'connect' can have trouble too, and it counts the connections not yet given back.
	async connect()
	{
		let tmpTrouble = (this.trouble && this.trouble('connect')) || {};
		if (tmpTrouble.Wait) { await new Promise((fResolve) => setTimeout(fResolve, tmpTrouble.Wait)); }
		if (tmpTrouble.Never) { await new Promise(() => {}); }
		if (tmpTrouble.Fail) { throw tmpTrouble.Fail; }
		let tmpClient = this.real ? await this.real.connect() : null;
		this.out++;
		return {
			release: (pError) => { this.out--; if (tmpClient) { tmpClient.release(pError); } },
			query: (pQuery) => ((typeof pQuery !== 'string') ? this.query(pQuery, tmpClient) : (tmpClient ? tmpClient.query(pQuery) : Promise.resolve({ rows: [] })))
		};
	}

	async query(pQuery, pClient)
	{
		let tmpKind = this.kind(pQuery.text);
		let tmpCount = Array.isArray(pQuery.values[0]) ? pQuery.values[0].length : 0;
		this.sent.push({ Kind: tmpKind, Count: tmpCount, Query: pQuery });
		this.running[tmpKind] = (this.running[tmpKind] || 0) + 1;
		this.mostAtOnce[tmpKind] = Math.max(this.mostAtOnce[tmpKind] || 0, this.running[tmpKind]);
		try
		{
			let tmpTrouble = (this.trouble && this.trouble(tmpKind, this.sent.filter((pSent) => pSent.Kind === tmpKind).length)) || {};
			if (tmpTrouble.Wait) { await new Promise((fResolve) => setTimeout(fResolve, tmpTrouble.Wait)); }
			let tmpAnswer = ((tmpTrouble.Fail || tmpTrouble.Never) && !tmpTrouble.After) ? null : await this.run(tmpKind, pQuery, pClient);
			if (tmpTrouble.Never) { await new Promise(() => {}); }
			if (tmpTrouble.Fail) { throw tmpTrouble.Fail; }
			return tmpAnswer;
		}
		finally
		{
			this.running[tmpKind]--;
		}
	}

	async run(pKind, pQuery, pClient)
	{
		if (pClient) { return pClient.query(pQuery); }
		let tmpValues = pQuery.values;
		if (pKind === 'look') { return { rows: [{ Found: this.exists ? 'OratorSession' : null }] }; }
		if (pKind === 'create') { this.exists = true; return { rows: [] }; }
		if (!this.exists) { throw Object.assign(new Error('relation "OratorSession" does not exist'), { code: '42P01' }); }
		// The conditions _beforeSQL writes: ("LastAccess" > 0 AND "LastAccess" < $1::bigint)
		let fBefore = (pRow, pColumns) => Array.from(pQuery.text.matchAll(/\("(LastAccess|CreatedAt|Stamp)" > 0 AND "\1" < \$(\d+)::bigint\)/g))
			.some((pMatch) => pColumns.includes(pMatch[1]) && (pRow[pMatch[1]] > 0) && (pRow[pMatch[1]] < tmpValues[Number(pMatch[2]) - 1]));
		let fLapsed = (pRow) => fBefore(pRow, ['LastAccess', 'CreatedAt']);
		if (pKind === 'read')
		{
			return { rows: Array.from(this.rows.values()).filter((pRow) => !pRow.Revoked && !fLapsed(pRow)).map((pRow) => Object.assign({}, pRow, { Stamp: String(pRow.Stamp) })) };
		}
		if (pKind === 'revoked')
		{
			return { rows: tmpValues[0].filter((pHash) => this.rows.has(pHash) && this.rows.get(pHash).Revoked).map((pHash) => ({ SessionHash: pHash })) };
		}
		let tmpChanged = 0;
		let tmpTaken = [];
		if (pKind === 'purge')
		{
			this.rows.forEach((pRow, pHash) =>
			{
				if (pRow.Revoked ? fBefore(pRow, ['Stamp']) : fLapsed(pRow)) { this.rows.delete(pHash); tmpChanged++; }
			});
			return { rows: [], rowCount: tmpChanged };
		}
		tmpValues[0].forEach((pHash, pIndex) =>
		{
			let tmpRow = this.rows.get(pHash);
			if (pKind === 'end')
			{
				this.rows.set(pHash, Object.assign({ SessionHash: pHash, CreatedAt: 0, LastAccess: 0 }, tmpRow, { SessionJSON: '', Stamp: tmpValues[1], Revoked: true }));
				tmpChanged++;
			}
			else if (!tmpRow || ((pKind === 'save') && !tmpRow.Revoked && (tmpRow.Stamp < tmpValues[4][pIndex])))
			{
				this.rows.set(pHash, { SessionHash: pHash, SessionJSON: tmpValues[1][pIndex], CreatedAt: tmpValues[2][pIndex], LastAccess: tmpValues[3][pIndex], Stamp: tmpValues[4][pIndex], Revoked: false });
				tmpTaken.push({ SessionHash: pHash });
				tmpChanged++;
			}
		});
		return { rows: tmpTaken, rowCount: tmpChanged };
	}

	// The table as it is now, however the statements above are being treated.
	async table()
	{
		if (!this.real) { return Array.from(this.rows.values()).map((pRow) => Object.assign({}, pRow)); }
		let tmpResult = await this.real.query('SELECT * FROM "OratorSession"');
		return tmpResult.rows.map((pRow) => Object.assign(pRow, { CreatedAt: Number(pRow.CreatedAt), LastAccess: Number(pRow.LastAccess), Stamp: Number(pRow.Stamp) }));
	}

	// As someone does by hand.
	async revoke(pHash)
	{
		if (this.real) { return this.real.query('UPDATE "OratorSession" SET "Revoked" = true WHERE "SessionHash" = $1', [pHash]); }
		this.rows.get(pHash).Revoked = true;
	}

	// A statement sent before, arriving once more.
	again(pQuery)
	{
		return this.real ? this.real.query(pQuery) : this.run(this.kind(pQuery.text), pQuery);
	}

	async drop()
	{
		if (this.real) { return this.real.query('DROP TABLE "OratorSession"'); }
		this.exists = false;
		this.rows.clear();
	}

	count(pKind)
	{
		return this.sent.filter((pSent) => pSent.Kind === pKind).length;
	}
}

module.exports = TestPool;
