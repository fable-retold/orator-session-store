/**
 * Orator Session Store: the sessions of an Orator server, held in memory and kept in PostgreSQL.
 *
 * It takes the place of orator-authentication's in-memory Map (get, set, delete), so a restart or a deploy
 * does not sign everyone out. Every read comes from memory. Writes go to PostgreSQL behind the request:
 *
 *   - A new session is saved at once. Everything waiting goes in one statement, and one save runs at a time,
 *     so a busy server uses one connection for it however many people sign in.
 *   - A session that changed in place (LastAccess, a context switch) is found and saved every SaveIntervalMS.
 *     One that did not change is not written.
 *   - A deleted session (a sign-out) is marked Revoked at once, on a connection of its own. confirmDelete()
 *     lets a sign-out wait for that. One that fails is tried again every RetryMS until it lands.
 *   - A row marked Revoked by hand is noticed when its session is next saved, and the session ends then.
 *
 * A write is safe to land late, twice or out of order, so there is no queue per session and a call that
 * PostgreSQL never answers can be given up:
 *
 *   - Revoked wins. A save never touches a revoked row, and revoking a session that has no row yet makes a
 *     revoked one, so the save that arrives after it finds it.
 *   - The newest save wins. Each carries a Stamp, always higher than the one before it, and changes only a row
 *     with a lower one.
 *
 * The store has a few connections of its own, made with the settings of the app's pool. So it never holds one that a
 * request is waiting for, a sign-out never waits behind the app's queries, and each has a time limit.
 *
 * A session past orator-authentication's own window (sessionTTL, from LastAccess when sliding and from CreatedAt
 * when not) is dropped from memory by the same timer, and its row is deleted. Its cookie is refused anyway, but
 * orator-authentication only drops it when that cookie comes back.
 *
 * The session ID is the cookie, a credential. The table holds its SHA-256, and the saved session has the ID taken
 * out, so reading the table or a backup of it signs nobody in. The ID is never logged.
 *
 * One process per table. A second process would not see the first one's sign-ins and sign-outs until it restarts.
 *
 * @author Steven Velozo <steven@velozo.com>
 * @license MIT
 */

const libCrypto = require('crypto');

const libFableServiceProviderBase = require('fable-serviceproviderbase');

const _DEFAULT_OPTIONS =
{
	Table: 'OratorSession',
	// How often to look for sessions that changed in place, and for ones past their window.
	SaveIntervalMS: 60 * 1000,
	// How often to delete the rows of ended sessions.
	PurgeIntervalMS: 10 * 60 * 1000,
	// The longest a session lives, from its sign-in, however much it is used. 0 is no limit.
	MaxAgeMS: 0,
	// The longest a sign-out waits for PostgreSQL before it answers.
	ConfirmTimeoutMS: 5 * 1000,
	// How long to wait before trying a failed sign-out again.
	RetryMS: 1000,
	// The longest stop() takes. A container is usually killed 10 seconds after it is told to stop.
	StopTimeoutMS: 8 * 1000,
	// How long PostgreSQL has for one statement, connecting included, before it counts as failed.
	CallTimeoutMS: 30 * 1000,
	// The most sessions in one statement.
	BatchSize: 250
};

const _TABLE_PATTERN = /^[A-Za-z_][A-Za-z0-9_]{0,62}$/;

// How long an ended session is remembered in memory. It has to be longer than any request that could still try to
// save it. Its Revoked row is kept at least as long, see _purge.
const _KEEP_ENDED_MS = 24 * 60 * 60 * 1000;

// One each for the saves, the sign-outs, and the load or the purge, so none waits for another.
const _CONNECTIONS = 3;

// How long a statement waits for a row or the table that something else has locked. Short, because a save holds the
// rows it already has while it waits, and a sign-out of one of those waits for the save.
const _LOCK_TIMEOUT_MS = 2000;

// A connection that is lost. What was using it fails by itself, but without a listener for this the process would end.
function _lostConnection()
{
}

class OratorSessionStore extends libFableServiceProviderBase
{
	/**
	 * @param {object} pFable - The Fable instance
	 * @param {object} [pOptions] - See _DEFAULT_OPTIONS, plus Pool: a pg Pool to connect as, instead of Meadow's.
	 * Options win over fable.settings.OratorSessionStore.
	 * @param {string} [pServiceHash] - The service hash
	 */
	constructor(pFable, pOptions, pServiceHash)
	{
		super(pFable, pOptions, pServiceHash);

		this.serviceType = 'OratorSessionStore';

		let tmpSettings = (this.fable.settings && this.fable.settings.OratorSessionStore) || {};
		this._Config = this._checkConfig(Object.assign({}, _DEFAULT_OPTIONS, tmpSettings, pOptions || {}));
		this._Table = `"${this._Config.Table}"`;

		// SHA-256 of the session ID -> { Session, Saved }. Saved is a digest of the JSON its row last took.
		this._Sessions = new Map();
		// The hashes of the sessions to save now.
		this._ToSave = new Set();
		// The hashes of the ended sessions whose rows are still to be marked Revoked.
		this._ToEnd = new Set();
		// Hash -> when it ended. A session in here is never held or loaded again.
		this._Ended = new Map();
		// Hash -> the callbacks waiting for its row to be marked Revoked.
		this._Waiting = new Map();

		this._Pool = null;
		this._Started = false;
		this._MemoryOnly = false;
		this._TableReady = false;
		this._Loaded = false;
		this._ImportFailed = false;
		this._Stamp = 0;
		this._LastPurge = 0;
		// What is failing at the moment, so an outage is logged once and not every time something is tried.
		this._Failing = new Set();

		this._Saving = null;
		this._Ending = null;
		this._Flushing = null;
		this._Timer = null;
		this._RetryTimer = null;
	}

	_checkConfig(pConfig)
	{
		if ((typeof pConfig.Table !== 'string') || !_TABLE_PATTERN.test(pConfig.Table))
		{
			throw new Error('OratorSessionStore: Table must be a plain identifier (letters, digits and _, at most 63 characters).');
		}
		['SaveIntervalMS', 'PurgeIntervalMS', 'ConfirmTimeoutMS', 'RetryMS', 'StopTimeoutMS', 'CallTimeoutMS', 'BatchSize'].forEach((pName) =>
		{
			if (!Number.isInteger(pConfig[pName]) || (pConfig[pName] < 1))
			{
				throw new Error(`OratorSessionStore: ${pName} must be a whole number above 0.`);
			}
		});
		if (!Number.isInteger(pConfig.MaxAgeMS) || (pConfig.MaxAgeMS < 0))
		{
			throw new Error('OratorSessionStore: MaxAgeMS must be a whole number, 0 for no limit.');
		}
		return pConfig;
	}

	// --------------------------------------------------------------------------
	// What orator-authentication uses. All of it answers from memory.
	// --------------------------------------------------------------------------

	/**
	 * @param {string} pSessionID - The session ID, as the cookie has it
	 * @returns {object|undefined} The session, by reference
	 */
	get(pSessionID)
	{
		let tmpEntry = this._Sessions.get(this._hash(pSessionID));
		if (!tmpEntry)
		{
			return undefined;
		}
		if (this._pastMaxAge(tmpEntry.Session, Date.now()))
		{
			this.delete(pSessionID);
			return undefined;
		}
		// A session loaded from its row has no SessionID. The cookie that found it is the ID.
		if (!tmpEntry.Session.SessionID)
		{
			tmpEntry.Session.SessionID = String(pSessionID);
		}
		return tmpEntry.Session;
	}

	/**
	 * Hold a session and save it, in the background. A session that has ended is not held again: session IDs are
	 * never reused, so this can only be a request that was still running when its person signed out. Nor is a bearer
	 * token's session, which orator-authentication builds again for every request.
	 *
	 * @param {string} pSessionID - The session ID
	 * @param {object} pSession - The session
	 * @returns {OratorSessionStore} this, as Map.set does
	 */
	set(pSessionID, pSession)
	{
		let tmpHash = this._hash(pSessionID);
		if (!pSession || (typeof pSession !== 'object') || pSession.ViaToken || this._Ended.has(tmpHash))
		{
			return this;
		}
		if (!pSession.SessionID)
		{
			// _serialize goes by it to keep the ID out of the row.
			pSession.SessionID = String(pSessionID);
		}
		this._Sessions.set(tmpHash, { Session: pSession, Saved: '' });
		if (!this._MemoryOnly)
		{
			this._ToSave.add(tmpHash);
			this._save();
		}
		return this;
	}

	/**
	 * End a session. It is gone from memory when this returns; its row is marked Revoked in the background.
	 *
	 * Until the saved sessions are loaded, or while an import has failed, one that is not held can still turn up later,
	 * so it is ended in the table too. Otherwise one that is not held has nothing to end, and a made-up cookie adds no row.
	 *
	 * @param {string} pSessionID - The session ID
	 * @returns {boolean} Whether the session was held
	 */
	delete(pSessionID)
	{
		let tmpHash = this._hash(pSessionID);
		let tmpHeld = this._Sessions.has(tmpHash);
		if (tmpHeld || (!this._MemoryOnly && (!this._Loaded || this._ImportFailed)))
		{
			this._end(tmpHash);
		}
		return tmpHeld;
	}

	/**
	 * Call back once the session's delete() is in PostgreSQL, so a restart cannot bring the session back. After
	 * ConfirmTimeoutMS it calls back with an error instead, and the store goes on trying.
	 *
	 * @param {string} pSessionID - The session ID, already passed to delete()
	 * @param {Function} fCallback - (pError)
	 */
	confirmDelete(pSessionID, fCallback)
	{
		let tmpHash = this._hash(pSessionID);
		if (!this._ToEnd.has(tmpHash))
		{
			return setImmediate(() => fCallback(null));
		}
		let tmpAnswered = false;
		let tmpTimer = null;
		let fAnswer = (pError) =>
		{
			if (tmpAnswered)
			{
				return;
			}
			tmpAnswered = true;
			clearTimeout(tmpTimer);
			// On its own turn, so an error thrown in the callback is not taken for a database failure.
			setImmediate(() => fCallback(pError || null));
		};
		tmpTimer = setTimeout(() => fAnswer(new Error(`PostgreSQL has not taken the sign-out after ${this._Config.ConfirmTimeoutMS} ms; it will be tried again.`)), this._Config.ConfirmTimeoutMS);
		this._Waiting.set(tmpHash, (this._Waiting.get(tmpHash) || []).concat(fAnswer));
	}

	has(pSessionID)
	{
		return this._Sessions.has(this._hash(pSessionID));
	}

	get size()
	{
		return this._Sessions.size;
	}

	/**
	 * Every session held, as fCallback(pSession, pSessionHash). A session loaded from its row has no SessionID
	 * until its cookie comes back.
	 */
	forEach(fCallback)
	{
		this._Sessions.forEach((pEntry, pHash) => fCallback(pEntry.Session, pHash));
	}

	/**
	 * End every session held: everyone has to sign in again.
	 */
	clear()
	{
		Array.from(this._Sessions.keys()).forEach((pHash) => this._end(pHash));
	}

	_end(pHash)
	{
		this._Sessions.delete(pHash);
		this._ToSave.delete(pHash);
		this._Ended.set(pHash, Date.now());
		if (!this._MemoryOnly)
		{
			this._ToEnd.add(pHash);
			this._sendEnds();
		}
	}

	// --------------------------------------------------------------------------
	// Starting and stopping
	// --------------------------------------------------------------------------

	/**
	 * Make the table if it is missing, load the sessions it holds, and start saving. Wait for this before the server
	 * listens. It never rejects: if PostgreSQL cannot be read, the store starts empty, says so in the log, and tries
	 * again every SaveIntervalMS.
	 *
	 * @returns {Promise<number>} How many sessions were loaded
	 */
	async start()
	{
		if (this._Started)
		{
			return 0;
		}
		this._Started = true;
		this._MemoryOnly = false;
		this._Loaded = false;
		this._Timer = setInterval(() => this.flush(), this._Config.SaveIntervalMS);
		this._Timer.unref();
		this._Pool = this._openPool();
		if (!this._Pool)
		{
			this._MemoryOnly = true;
			this._ToSave.clear();
			this._ToEnd.forEach((pHash) => this._answerWaiting(pHash));
			this._ToEnd.clear();
			this.log.warn('OratorSessionStore: there is no PostgreSQL connection pool, so sessions are in memory only and a restart signs everyone out.');
			return 0;
		}
		let tmpLoaded = await this._load();
		this._sendEnds();
		this._save();
		return tmpLoaded;
	}

	/**
	 * Save what has changed, send the sign-outs that are waiting, and stop. What fails is tried again until
	 * StopTimeoutMS is up. Stop the server first, so that nobody signs in or out after it. Sessions stay readable in
	 * memory.
	 */
	async stop()
	{
		clearInterval(this._Timer);
		this._Timer = null;
		let tmpLeft = 0;
		if (this._Started && !this._MemoryOnly)
		{
			let tmpTimer = null;
			let tmpLate = new Promise((fResolve) =>
			{
				tmpTimer = setTimeout(fResolve, this._Config.StopTimeoutMS);
			});
			await Promise.race([this._finish(), tmpLate]);
			clearTimeout(tmpTimer);
			tmpLeft = this._ToSave.size + this._ToEnd.size + ((this._Saving || this._Ending || this._Flushing) ? 1 : 0);
			if (tmpLeft > 0)
			{
				this.log.warn(`OratorSessionStore: stopped before PostgreSQL had taken everything. Waiting were ${this._ToEnd.size} sign-out(s), whose sessions a restart may bring back, and ${this._ToSave.size} session(s) to save.`);
			}
		}
		clearTimeout(this._RetryTimer);
		this._RetryTimer = null;
		this._Started = false;
		let tmpPool = this._Pool;
		this._Pool = null;
		if (tmpPool && tmpPool.OratorSessionStoreOwn)
		{
			let tmpEnded = tmpPool.end();
			if (tmpLeft < 1)
			{
				await tmpEnded;
			}
		}
	}

	async _finish()
	{
		// A flush already under way has looked at the sessions, and would miss a change made since.
		await this._Flushing;
		await this._sweep();
		while (this._Started && (this._ToSave.size || this._ToEnd.size || this._Saving || this._Ending))
		{
			this._sendEnds();
			await Promise.all([this._save(), this._Ending]);
			if (this._ToSave.size || this._ToEnd.size)
			{
				await new Promise((fResolve) => setTimeout(fResolve, this._Config.RetryMS));
			}
		}
	}

	/**
	 * Take over sessions another store kept, so moving to this one signs nobody out. Call it after start(). A
	 * session past its window is left out, and so is one this store already has, ended or not.
	 *
	 * @param {Array<{SessionID: string, SessionHash: string, Session: object}>|function} pSessions - Each with its
	 * SessionID or, from a store that kept only that, SessionHash: the SHA-256 of the ID, in hex. Or a function that
	 * reads them and returns a promise for them, so that failing to read them counts as a failed import too.
	 * @returns {Promise<number>} How many were taken over. Rejects when they cannot be read or PostgreSQL does not take
	 * them, so the caller knows to keep the old ones and try again.
	 */
	async importSessions(pSessions)
	{
		if (!this._Started || this._MemoryOnly)
		{
			throw new Error('OratorSessionStore: importSessions needs a started store with PostgreSQL behind it.');
		}
		let tmpImported = 0;
		try
		{
			let tmpRows = this._importRows((typeof pSessions === 'function') ? await pSessions() : pSessions);
			if (tmpRows.length > 0)
			{
				await this._makeTable();
				for (let i = 0; i < tmpRows.length; i += this._Config.BatchSize)
				{
					let tmpResult = await this._query(this._insertSQL('ON CONFLICT ("SessionHash") DO NOTHING'), this._columns(tmpRows.slice(i, i + this._Config.BatchSize)));
					tmpImported += tmpResult.rowCount;
				}
				// Read them back rather than hold them from here: the table knows which had already ended.
				await this._read();
			}
		}
		catch (pError)
		{
			// Some may be in the table all the same, so have the next flush load it again.
			this._ImportFailed = true;
			this._Loaded = false;
			throw pError;
		}
		this._ImportFailed = false;
		return tmpImported;
	}

	// The sessions of an import that are usable and within their window, as rows.
	_importRows(pSessions)
	{
		let tmpNow = Date.now();
		let tmpRows = new Map();
		let tmpUnknown = 0;
		pSessions.forEach((pImport) =>
		{
			let tmpSession = pImport.Session;
			let tmpHash = pImport.SessionHash ? String(pImport.SessionHash).toLowerCase() : (pImport.SessionID ? this._hash(pImport.SessionID) : '');
			if (!/^[0-9a-f]{64}$/.test(tmpHash))
			{
				tmpUnknown++;
				return;
			}
			if (!tmpSession || (typeof tmpSession !== 'object') || this._lapsed(tmpSession, tmpNow))
			{
				return;
			}
			let tmpRow = this._row(tmpHash, pImport.SessionID ? Object.assign({}, tmpSession, { SessionID: String(pImport.SessionID) }) : tmpSession);
			if (tmpRow)
			{
				tmpRows.set(tmpHash, tmpRow);
			}
		});
		if (tmpUnknown > 0)
		{
			this.log.warn(`OratorSessionStore: ${tmpUnknown} session(s) could not be taken over: they have no SessionID, and no SHA-256 in hex as SessionHash.`);
		}
		return this._inOrder(Array.from(tmpRows.values()));
	}

	async _load()
	{
		try
		{
			await this._makeTable();
			let tmpLoaded = await this._read();
			this._Loaded = true;
			this._worked('load');
			this.log.info(`OratorSessionStore: loaded ${tmpLoaded} session(s) from PostgreSQL.`);
			return tmpLoaded;
		}
		catch (pError)
		{
			this._failed('load', 'could not load the saved sessions, so everyone who was signed in looks signed out until it can', pError);
			return 0;
		}
	}

	// Hold every live session in the table that is not held already.
	async _read()
	{
		let tmpValues = [];
		let tmpResult = await this._query(`SELECT "SessionHash", "SessionJSON", "Stamp" FROM ${this._Table} WHERE NOT "Revoked" AND NOT (${this._lapsedSQL(tmpValues)})`, tmpValues);
		let tmpRead = 0;
		tmpResult.rows.forEach((pRow) =>
		{
			this._Stamp = Math.max(this._Stamp, Number(pRow.Stamp) || 0);
			if (this._Sessions.has(pRow.SessionHash) || this._Ended.has(pRow.SessionHash))
			{
				return;
			}
			try
			{
				let tmpSession = JSON.parse(pRow.SessionJSON);
				if (tmpSession && (typeof tmpSession === 'object'))
				{
					this._Sessions.set(pRow.SessionHash, { Session: tmpSession, Saved: this._digest(pRow.SessionJSON) });
					tmpRead++;
				}
			}
			catch (pParseError)
			{
				this.log.warn('OratorSessionStore: a saved session could not be read, so its person has to sign in again.');
			}
		});
		return tmpRead;
	}

	// --------------------------------------------------------------------------
	// The timer
	// --------------------------------------------------------------------------

	/**
	 * Save the sessions that changed in place, drop the ones past their window, and delete the rows of ended ones when
	 * that is due. The timer runs this. One runs at a time: a call during a flush gets that flush.
	 *
	 * @returns {Promise<void>} Resolves when its statements have been answered. Never rejects.
	 */
	flush()
	{
		if (!this._Flushing)
		{
			this._Flushing = this._flush()
				.catch((pError) => this.log.error(`OratorSessionStore: a flush stopped early (${this._message(pError)}).`))
				.then(() =>
				{
					this._Flushing = null;
				});
		}
		return this._Flushing;
	}

	async _flush()
	{
		if (this._Started && !this._MemoryOnly && !this._Loaded)
		{
			await this._load();
		}
		await this._sweep();
		if (this._Started && !this._MemoryOnly)
		{
			this._sendEnds();
			await this._save();
			await this._purge();
		}
	}

	// Look at every session once, giving other work a turn as it goes.
	async _sweep()
	{
		let tmpLooked = 0;
		for (let [tmpHash, tmpEntry] of this._Sessions)
		{
			tmpLooked++;
			if ((tmpLooked % this._Config.BatchSize) === 0)
			{
				await new Promise((fResolve) => setImmediate(fResolve));
			}
			if (this._Sessions.get(tmpHash) !== tmpEntry)
			{
				// Ended or replaced during that turn.
				continue;
			}
			if (this._lapsed(tmpEntry.Session, Date.now()))
			{
				// No need to mark the row: _read leaves it out and _purge deletes it.
				this._Sessions.delete(tmpHash);
				this._ToSave.delete(tmpHash);
			}
			else if (!this._MemoryOnly && this._changed(tmpEntry))
			{
				this._ToSave.add(tmpHash);
			}
		}
		let tmpForget = Date.now() - _KEEP_ENDED_MS;
		this._Ended.forEach((pEnded, pHash) =>
		{
			if ((pEnded < tmpForget) && !this._ToEnd.has(pHash))
			{
				this._Ended.delete(pHash);
			}
		});
	}

	async _purge()
	{
		if ((Date.now() - this._LastPurge) < this._Config.PurgeIntervalMS)
		{
			return;
		}
		try
		{
			// A Revoked row stays for as long as the session it ended could have lasted: an older copy of that session,
			// from another store or a backup, is past its window by then. With no window it stays for good.
			let tmpWindow = this._window();
			let tmpValues = [];
			let tmpLapsed = this._lapsedSQL(tmpValues);
			let tmpRevoked = this._beforeSQL('"Stamp"', Date.now() - Math.max(_KEEP_ENDED_MS, tmpWindow ? tmpWindow.TTL : Infinity), tmpValues);
			await this._query(`DELETE FROM ${this._Table} WHERE (NOT "Revoked" AND (${tmpLapsed})) OR ("Revoked" AND ${tmpRevoked})`, tmpValues);
			this._LastPurge = Date.now();
			this._worked('purge');
		}
		catch (pError)
		{
			this._failed('purge', 'could not delete the rows of ended sessions', pError);
		}
	}

	// --------------------------------------------------------------------------
	// Writing. Each of these runs once at a time and takes everything that is waiting.
	// --------------------------------------------------------------------------

	// Resolves once nothing is waiting to be saved, or a save has failed. What failed waits for the next one.
	_save()
	{
		if (!this._Started || this._MemoryOnly)
		{
			return Promise.resolve();
		}
		if (!this._Saving)
		{
			this._Saving = this._saveWaiting().then((pWorked) =>
			{
				this._Saving = null;
				if (pWorked && (this._ToSave.size > 0))
				{
					this._save();
				}
			});
		}
		return this._Saving;
	}

	async _saveWaiting()
	{
		// Sessions set in the same turn go together.
		await new Promise((fResolve) => setImmediate(fResolve));
		let tmpRows = [];
		try
		{
			await this._makeTable();
			while (this._Started && (this._ToSave.size > 0))
			{
				tmpRows = this._takeRows();
				if (tmpRows.length > 0)
				{
					let tmpResult = await this._query(this._insertSQL('ON CONFLICT ("SessionHash") DO UPDATE SET "SessionJSON" = EXCLUDED."SessionJSON", "CreatedAt" = EXCLUDED."CreatedAt",'
						+ ' "LastAccess" = EXCLUDED."LastAccess", "Stamp" = EXCLUDED."Stamp" WHERE NOT s."Revoked" AND s."Stamp" < EXCLUDED."Stamp" RETURNING "SessionHash"'), this._columns(tmpRows));
					await this._dropRevoked(tmpRows, tmpResult.rows);
					tmpRows.forEach((pRow) =>
					{
						pRow.Entry.Saved = pRow.Digest;
					});
				}
			}
			this._worked('save');
			return true;
		}
		catch (pError)
		{
			tmpRows.forEach((pRow) =>
			{
				if (this._Sessions.has(pRow.SessionHash))
				{
					this._ToSave.add(pRow.SessionHash);
				}
			});
			this._failed('save', 'could not save sessions; they are still signed in, and saving is tried again', pError);
			return false;
		}
	}

	// A row that did not take its save is Revoked. If the session is still held, someone marked the row by hand.
	async _dropRevoked(pRows, pTaken)
	{
		if (pTaken.length >= pRows.length)
		{
			return;
		}
		let tmpTaken = new Set(pTaken.map((pRow) => pRow.SessionHash));
		let tmpRefused = pRows.map((pRow) => pRow.SessionHash).filter((pHash) => !tmpTaken.has(pHash));
		let tmpRevoked = await this._query(`SELECT "SessionHash" FROM ${this._Table} WHERE "Revoked" AND "SessionHash" = ANY($1::text[])`, [tmpRefused]);
		tmpRevoked.rows.forEach((pRow) =>
		{
			this._Sessions.delete(pRow.SessionHash);
			this._ToSave.delete(pRow.SessionHash);
			this._Ended.set(pRow.SessionHash, Date.now());
		});
	}

	// Take up to BatchSize sessions off the list of those waiting, as rows.
	_takeRows()
	{
		let tmpRows = [];
		for (let tmpHash of this._ToSave)
		{
			if (tmpRows.length >= this._Config.BatchSize)
			{
				break;
			}
			this._ToSave.delete(tmpHash);
			let tmpEntry = this._Sessions.get(tmpHash);
			let tmpRow = tmpEntry ? this._row(tmpHash, tmpEntry.Session) : null;
			if (tmpRow)
			{
				tmpRow.Entry = tmpEntry;
				tmpRows.push(tmpRow);
			}
			else if (tmpEntry)
			{
				this.log.warn('OratorSessionStore: a session cannot be saved as JSON without its session ID, so it is in memory only.');
			}
		}
		return this._inOrder(tmpRows);
	}

	// By their hashes, as _sendWaitingEnds has them, so that two statements running together cannot deadlock.
	_inOrder(pRows)
	{
		return pRows.sort((pLeft, pRight) => ((pLeft.SessionHash < pRight.SessionHash) ? -1 : 1));
	}

	_sendEnds()
	{
		if (this._Ending || !this._Started || this._MemoryOnly || (this._ToEnd.size < 1))
		{
			return;
		}
		clearTimeout(this._RetryTimer);
		this._RetryTimer = null;
		this._Ending = this._sendWaitingEnds().then((pWorked) =>
		{
			this._Ending = null;
			if (pWorked)
			{
				return this._sendEnds();
			}
			if (this._Started)
			{
				this._RetryTimer = setTimeout(() => this._sendEnds(), this._Config.RetryMS);
				this._RetryTimer.unref();
			}
		});
	}

	async _sendWaitingEnds()
	{
		try
		{
			await this._makeTable();
			while (this._Started && (this._ToEnd.size > 0))
			{
				let tmpHashes = Array.from(this._ToEnd).slice(0, this._Config.BatchSize).sort();
				await this._query(`INSERT INTO ${this._Table} AS s ("SessionHash", "SessionJSON", "CreatedAt", "LastAccess", "Stamp", "Revoked") SELECT u.h, '', 0, 0, $2::bigint, true FROM unnest($1::text[]) AS u(h)`
					+ ' ON CONFLICT ("SessionHash") DO UPDATE SET "SessionJSON" = \'\', "Stamp" = EXCLUDED."Stamp", "Revoked" = true', [tmpHashes, this._nextStamp()]);
				tmpHashes.forEach((pHash) =>
				{
					this._ToEnd.delete(pHash);
					this._answerWaiting(pHash);
				});
			}
			this._worked('end');
			return true;
		}
		catch (pError)
		{
			this._failed('end', 'a sign-out has not reached PostgreSQL. It is tried again until it does; a restart before then would bring that session back', pError);
			return false;
		}
	}

	_answerWaiting(pHash)
	{
		let tmpWaiting = this._Waiting.get(pHash) || [];
		this._Waiting.delete(pHash);
		tmpWaiting.forEach((fAnswer) => fAnswer(null));
	}

	// --------------------------------------------------------------------------
	// Sessions and rows
	// --------------------------------------------------------------------------

	_hash(pSessionID)
	{
		return this._digest(String(pSessionID));
	}

	_digest(pText)
	{
		return libCrypto.createHash('sha256').update(pText).digest('hex');
	}

	// Whether the session is past its window: the test orator-authentication makes when a cookie comes back.
	_lapsed(pSession, pNow)
	{
		let tmpWindow = this._window();
		return (!!tmpWindow && ((pNow - (tmpWindow.Sliding ? pSession.LastAccess : pSession.CreatedAt)) > tmpWindow.TTL))
			|| this._pastMaxAge(pSession, pNow);
	}

	_pastMaxAge(pSession, pNow)
	{
		return (this._Config.MaxAgeMS > 0) && ((pNow - pSession.CreatedAt) > this._Config.MaxAgeMS);
	}

	// The TTL can be text: a setting filled in from an environment variable is. orator-authentication compares with it
	// as a number, and so does this.
	_window()
	{
		let tmpAuthentication = this.fable.OratorAuthentication;
		let tmpTTL = tmpAuthentication ? Number(tmpAuthentication.sessionTTL) : NaN;
		return Number.isNaN(tmpTTL) ? null : { TTL: tmpTTL, Sliding: !!tmpAuthentication.slidingSession };
	}

	// _lapsed as a condition on a row.
	_lapsedSQL(pValues)
	{
		let tmpNow = Date.now();
		let tmpWindow = this._window();
		let tmpConditions = [];
		if (tmpWindow)
		{
			tmpConditions.push(this._beforeSQL(tmpWindow.Sliding ? '"LastAccess"' : '"CreatedAt"', tmpNow - tmpWindow.TTL, pValues));
		}
		if (this._Config.MaxAgeMS > 0)
		{
			tmpConditions.push(this._beforeSQL('"CreatedAt"', tmpNow - this._Config.MaxAgeMS, pValues));
		}
		return tmpConditions.length ? tmpConditions.join(' OR ') : 'false';
	}

	// Whether a column's time is before pTime. A time of 0 is one the session did not have, which is before nothing, and
	// nothing is before a pTime under 0, as a window with no end makes it.
	_beforeSQL(pColumn, pTime, pValues)
	{
		if (!(pTime > 0))
		{
			return 'false';
		}
		pValues.push(Math.floor(pTime));
		return `(${pColumn} > 0 AND ${pColumn} < $${pValues.length}::bigint)`;
	}

	// The session as its row holds it: JSON without the session ID, wherever in the session it is. Null when it cannot
	// be written that way. It is plain ASCII, so a database in any encoding takes it.
	_serialize(pSession)
	{
		let tmpJSON = this._withoutID(pSession);
		return (tmpJSON === null) ? null : tmpJSON.replace(/[^\x00-\x7e]/g, (pCharacter) => `\\u${pCharacter.charCodeAt(0).toString(16).padStart(4, '0')}`);
	}

	_withoutID(pSession)
	{
		try
		{
			let tmpSessionID = (typeof pSession.SessionID === 'string') ? pSession.SessionID : '';
			let tmpCopy = Object.assign({}, pSession);
			delete tmpCopy.SessionID;
			let tmpJSON = JSON.stringify(tmpCopy);
			if (!tmpSessionID)
			{
				return tmpJSON;
			}
			let tmpAsJSON = JSON.stringify(tmpSessionID).slice(1, -1);
			if (tmpJSON.includes(tmpAsJSON))
			{
				tmpJSON = JSON.stringify(tmpCopy, (pKey, pValue) => (((typeof pValue === 'string') && pValue.includes(tmpSessionID)) ? undefined : pValue));
			}
			return tmpJSON.includes(tmpAsJSON) ? null : tmpJSON;
		}
		catch (pError)
		{
			return null;
		}
	}

	_changed(pEntry)
	{
		let tmpJSON = this._serialize(pEntry.Session);
		return (tmpJSON !== null) && (this._digest(tmpJSON) !== pEntry.Saved);
	}

	_row(pHash, pSession)
	{
		let tmpJSON = this._serialize(pSession);
		if (tmpJSON === null)
		{
			return null;
		}
		return (
			{
				SessionHash: pHash,
				SessionJSON: tmpJSON,
				CreatedAt: this._time(pSession.CreatedAt),
				LastAccess: this._time(pSession.LastAccess),
				Stamp: this._nextStamp(),
				Digest: this._digest(tmpJSON)
			});
	}

	_time(pValue)
	{
		let tmpTime = Math.floor(Number(pValue));
		return (Number.isSafeInteger(tmpTime) && (tmpTime > 0)) ? tmpTime : 0;
	}

	// The time in milliseconds, or one more than the last Stamp when that is higher.
	_nextStamp()
	{
		this._Stamp = Math.max(Date.now(), this._Stamp + 1);
		return this._Stamp;
	}

	// --------------------------------------------------------------------------
	// PostgreSQL
	// --------------------------------------------------------------------------

	_insertSQL(pOnConflict)
	{
		return `INSERT INTO ${this._Table} AS s ("SessionHash", "SessionJSON", "CreatedAt", "LastAccess", "Stamp")`
			+ ` SELECT * FROM unnest($1::text[], $2::text[], $3::bigint[], $4::bigint[], $5::bigint[]) ${pOnConflict}`;
	}

	_columns(pRows)
	{
		return ['SessionHash', 'SessionJSON', 'CreatedAt', 'LastAccess', 'Stamp'].map((pColumn) => pRows.map((pRow) => pRow[pColumn]));
	}

	// The store's own connections, with the settings of the pool it was given or of Meadow's. A Pool that is not pg's own
	// has no settings to go by and is used as it is.
	_openPool()
	{
		let tmpGiven = this._Config.Pool || (this.fable.MeadowPostgreSQLProvider && this.fable.MeadowPostgreSQLProvider.pool) || null;
		if (!tmpGiven || !tmpGiven.options)
		{
			return tmpGiven;
		}
		// pg hides the password from a copy.
		let tmpPool = new tmpGiven.constructor(Object.assign({}, tmpGiven.options,
			{ password: tmpGiven.options.password, min: 0, max: _CONNECTIONS, connectionTimeoutMillis: this._Config.CallTimeoutMS, allowExitOnIdle: true }));
		tmpPool.OratorSessionStoreOwn = true;
		// PostgreSQL closes its connections when it restarts, and the pool opens another when it needs one. Without these
		// two listeners the process would end. The second is there from the moment a connection is made: pg hands one
		// over a moment before the statement that asked for it can add a listener.
		tmpPool.on('error', (pError) => this._failed('connection', 'PostgreSQL closed a connection', pError));
		tmpPool.on('connect', (pClient) => pClient.on('error', _lostConnection));
		return tmpPool;
	}

	// One statement. Rejects when it fails or has not been answered after CallTimeoutMS. Its connection is closed then,
	// which undoes the statement unless it was already committed.
	async _query(pText, pValues)
	{
		let tmpCall = { Client: null, GivenUp: false };
		let tmpTimer = null;
		let tmpLate = new Promise((fResolve, fReject) =>
		{
			tmpTimer = setTimeout(() => fReject(new Error(`no answer after ${this._Config.CallTimeoutMS} ms`)), this._Config.CallTimeoutMS);
			tmpTimer.unref();
		});
		try
		{
			let tmpResult = await Promise.race([this._send(tmpCall, pText, pValues), tmpLate]);
			tmpCall.Client.release();
			this._worked('connection');
			return tmpResult;
		}
		catch (pError)
		{
			tmpCall.GivenUp = true;
			if (tmpCall.Client)
			{
				// With an error, the pool closes the connection rather than use it again.
				tmpCall.Client.release(pError);
			}
			if (pError.code === '42P01')
			{
				// The table is gone. Make it again before the next statement, and have the next flush save everyone.
				this._TableReady = false;
				this._Sessions.forEach((pEntry) =>
				{
					pEntry.Saved = '';
				});
			}
			throw pError;
		}
		finally
		{
			clearTimeout(tmpTimer);
		}
	}

	// In a transaction, so that it can have time limits of its own: PostgreSQL then gives up as well, and leaves nothing
	// behind that holds rows. Closing a connection does not do that for a statement that is waiting for a lock.
	async _send(pCall, pText, pValues)
	{
		if (!this._Pool)
		{
			throw new Error('the store has stopped');
		}
		let tmpClient = await this._Pool.connect();
		if (pCall.GivenUp)
		{
			tmpClient.release();
			return null;
		}
		pCall.Client = tmpClient;
		let tmpLimit = this._Config.CallTimeoutMS;
		await tmpClient.query(`BEGIN; SET LOCAL statement_timeout = ${tmpLimit}; SET LOCAL idle_in_transaction_session_timeout = ${tmpLimit}; SET LOCAL lock_timeout = ${Math.min(_LOCK_TIMEOUT_MS, tmpLimit)}`);
		let tmpResult = await tmpClient.query({ text: pText, values: pValues });
		await tmpClient.query('COMMIT');
		return tmpResult;
	}

	// Look before making it: CREATE TABLE needs a right on the schema even when the table is there.
	async _makeTable()
	{
		if (this._TableReady)
		{
			return;
		}
		let tmpFound = await this._query('SELECT to_regclass($1)::text AS "Found"', [this._Table]);
		if (!tmpFound.rows[0].Found)
		{
			try
			{
				await this._query(`CREATE TABLE IF NOT EXISTS ${this._Table} ("SessionHash" text PRIMARY KEY, "SessionJSON" text NOT NULL, "CreatedAt" bigint NOT NULL,`
					+ ' "LastAccess" bigint NOT NULL, "Stamp" bigint NOT NULL, "Revoked" boolean NOT NULL DEFAULT false)', []);
			}
			catch (pError)
			{
				// Someone else was making it at the same moment, and has.
				if (!pError || ((pError.code !== '23505') && (pError.code !== '42P07')))
				{
					throw pError;
				}
			}
		}
		this._TableReady = true;
	}

	// --------------------------------------------------------------------------
	// The log. A session ID, or its hash, never goes in it.
	// --------------------------------------------------------------------------

	_message(pError)
	{
		return (pError && pError.message) || String(pError);
	}

	_failed(pWhat, pText, pError)
	{
		if (!this._Failing.has(pWhat))
		{
			this._Failing.add(pWhat);
			this.log.error(`OratorSessionStore: ${pText} (${this._message(pError)}).`);
		}
	}

	_worked(pWhat)
	{
		if (this._Failing.delete(pWhat))
		{
			this.log.info(`OratorSessionStore: PostgreSQL is answering again (${pWhat}).`);
		}
	}
}

module.exports = OratorSessionStore;
