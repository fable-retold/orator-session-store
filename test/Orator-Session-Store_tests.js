/**
 * Every test here runs on a stand-in for PostgreSQL (Test-Pool.js). With ORATOR_SESSION_STORE_TEST_URL set to a
 * connection URL, they all run again on that database, in a schema made for the run and dropped after it.
 */

const libAssert = require('assert');
const libCrypto = require('crypto');

const libFable = require('fable');

const libOratorSessionStore = require('../source/Orator-Session-Store.js');
const libTestPool = require('./Test-Pool.js');

const _DAY = 24 * 60 * 60 * 1000;
const _URL = process.env.ORATOR_SESSION_STORE_TEST_URL;

const hash = (pSessionID) => libCrypto.createHash('sha256').update(pSessionID).digest('hex');
const pause = (pMS) => new Promise((fResolve) => setTimeout(fResolve, pMS));
const session = (pSessionID, pIDUser, pAge) => ({ SessionID: pSessionID, UserRecord: { IDUser: pIDUser }, CreatedAt: Date.now() - (pAge || 0), LastAccess: Date.now() - (pAge || 0) });

async function until(fCheck, pWhat)
{
	for (let i = 0; i < 300; i++)
	{
		if (await fCheck()) { return; }
		await pause(10);
	}
	libAssert.fail(`Waited 3 seconds for: ${pWhat}`);
}

const _DATABASES = [{ Name: 'on a stand-in database' }];
if (_URL) { _DATABASES.push({ Name: 'on PostgreSQL', URL: _URL }); }

_DATABASES.forEach((pDatabase) =>
{
	suite(`Orator Session Store, ${pDatabase.Name}`, () =>
	{
		let _RealPool = null;
		let _Schema = '';
		let _Pool = null;
		let _Stores = [];
		let _Log = [];

		suiteSetup(async () =>
		{
			if (!pDatabase.URL) { return; }
			const libPG = require('pg');
			_Schema = `orator_session_store_test_${libCrypto.randomBytes(6).toString('hex')}`;
			_RealPool = new libPG.Pool({ connectionString: pDatabase.URL, options: `-c search_path=${_Schema}`, application_name: _Schema });
			// This is the app's pool, and the tests cut its connections too.
			_RealPool.on('error', () => {});
			_RealPool.on('connect', (pClient) => pClient.on('error', () => {}));
			await _RealPool.query(`CREATE SCHEMA ${_Schema}`);
		});
		suiteTeardown(async () =>
		{
			if (!_RealPool) { return; }
			await _RealPool.query(`DROP SCHEMA ${_Schema} CASCADE`);
			await _RealPool.end();
		});
		setup(async () =>
		{
			if (_RealPool) { await _RealPool.query('DROP TABLE IF EXISTS "OratorSession"'); }
			_Pool = new libTestPool(_RealPool);
			_Log = [];
		});
		teardown(async () =>
		{
			_Pool.trouble = null;
			for (let tmpStore of _Stores) { await tmpStore.stop(); }
			_Stores = [];
		});

		// A store as a server that has just started has it. The timer is out of the way: tests call flush().
		let fMake = (pOptions, pAuthentication) =>
		{
			let tmpFable = new libFable({ Product: 'OratorSessionStoreTests', LogStreams: [{ level: 'fatal' }] });
			tmpFable.OratorAuthentication = Object.assign({ sessionTTL: _DAY, slidingSession: true }, pAuthentication);
			tmpFable.serviceManager.addServiceType('OratorSessionStore', libOratorSessionStore);
			let tmpStore = tmpFable.serviceManager.instantiateServiceProvider('OratorSessionStore', Object.assign({ Pool: _Pool, SaveIntervalMS: 3600000, RetryMS: 20 }, pOptions));
			['info', 'warn', 'error'].forEach((pLevel) => { tmpStore.log = Object.assign({}, tmpStore.log, { [pLevel]: (pLine) => _Log.push(`${pLevel} ${pLine}`) }); });
			_Stores.push(tmpStore);
			return tmpStore;
		};
		let fStart = async (pOptions, pAuthentication) =>
		{
			let tmpStore = fMake(pOptions, pAuthentication);
			await tmpStore.start();
			return tmpStore;
		};
		// Nothing left to save or to end.
		let fSettled = (pStore) => until(() => !pStore._Saving && !pStore._Ending && !pStore._ToSave.size && !pStore._ToEnd.size, 'the store to have written everything');
		let fRow = async (pSessionID) => (await _Pool.table()).find((pRow) => pRow.SessionHash === hash(pSessionID));
		let fLogged = (pLevel) => _Log.filter((pLine) => pLine.indexOf(pLevel) === 0);

		suite('Holding sessions', () =>
		{
			test('a session is read back as the same object, before anything is saved', async () =>
			{
				let tmpStore = await fStart();
				let tmpSession = session('one', 1);
				libAssert.strictEqual(tmpStore.set('one', tmpSession), tmpStore);
				libAssert.strictEqual(tmpStore.get('one'), tmpSession);
				libAssert.strictEqual(tmpStore.has('one'), true);
				libAssert.strictEqual(tmpStore.size, 1);
				libAssert.strictEqual(tmpStore.get('two'), undefined);
				let tmpSeen = [];
				tmpStore.forEach((pSession, pHash) => tmpSeen.push([pSession, pHash]));
				libAssert.deepStrictEqual(tmpSeen, [[tmpSession, hash('one')]]);
			});

			test('a restart keeps everyone signed in, and gives a session its ID back from the cookie', async () =>
			{
				let tmpStore = await fStart();
				tmpStore.set('one', session('one', 1));
				tmpStore.set('two', session('two', 2));
				await fSettled(tmpStore);
				let tmpNext = await fStart();
				libAssert.strictEqual(tmpNext.size, 2);
				libAssert.strictEqual(tmpNext.get('one').UserRecord.IDUser, 1);
				libAssert.strictEqual(tmpNext.get('one').SessionID, 'one');
				await tmpNext.flush();
				libAssert.strictEqual(_Pool.count('save'), 1, 'a session that was only loaded is not saved again');
			});

			test('a session that has ended is not held again by a request that was still running', async () =>
			{
				let tmpStore = await fStart();
				let tmpSession = session('one', 1);
				tmpStore.set('one', tmpSession);
				libAssert.strictEqual(tmpStore.delete('one'), true);
				libAssert.strictEqual(tmpStore.delete('one'), false);
				tmpStore.set('one', tmpSession);
				libAssert.strictEqual(tmpStore.get('one'), undefined);
				await fSettled(tmpStore);
				libAssert.strictEqual((await fRow('one')).Revoked, true);
			});

			test('ending a session nobody has adds no row, so made-up cookies cannot fill the table', async () =>
			{
				let tmpStore = await fStart();
				libAssert.strictEqual(tmpStore.delete('made up'), false);
				libAssert.strictEqual(await new Promise((fResolve) => tmpStore.confirmDelete('made up', fResolve)), null);
				libAssert.strictEqual(_Pool.count('end'), 0);
				libAssert.strictEqual(tmpStore._Ended.size, 0);
			});

			test('a bearer token\'s session and something that is not a session are not held', async () =>
			{
				let tmpStore = await fStart();
				tmpStore.set('token', Object.assign(session('token', 1), { ViaToken: true }));
				tmpStore.set('nothing', null);
				tmpStore.set('text', 'text');
				libAssert.strictEqual(tmpStore.size, 0);
				await tmpStore.flush();
				libAssert.strictEqual(_Pool.count('save'), 0);
			});
		});

		suite('The session ID stays out of the table and the log', () =>
		{
			const _ID = 'f47ac10b-58cc-4372-a567-0e02b2c3d479';

			test('the row has its hash, and the session is saved without it, wherever it is', async () =>
			{
				let tmpStore = await fStart();
				let tmpSession = Object.assign(session(_ID, 1), { Copy: _ID, Deep: { List: [_ID, 'kept'], Link: `https://host/?s=${_ID}` } });
				tmpStore.set(_ID, tmpSession);
				await fSettled(tmpStore);
				let tmpRows = await _Pool.table();
				libAssert.strictEqual(tmpRows.length, 1);
				libAssert.strictEqual(tmpRows[0].SessionHash, hash(_ID));
				libAssert.ok(!JSON.stringify(tmpRows).includes(_ID));
				libAssert.deepStrictEqual(JSON.parse(tmpRows[0].SessionJSON).Deep, { List: [null, 'kept'] });
				libAssert.strictEqual(tmpSession.SessionID, _ID, 'the session in memory is left as it was');
				libAssert.strictEqual(tmpSession.Copy, _ID);
			});

			test('a session handed over without its ID, and with a copy of it elsewhere, is saved without it too', async () =>
			{
				let tmpStore = await fStart();
				tmpStore.set(_ID, { UserRecord: { IDUser: 1 }, CreatedAt: Date.now(), LastAccess: Date.now(), Copy: _ID });
				await fSettled(tmpStore);
				libAssert.ok(!JSON.stringify(await _Pool.table()).includes(_ID));
				libAssert.strictEqual(tmpStore.get(_ID).SessionID, _ID);
			});

			test('the row is plain ASCII, and every character comes back', async () =>
			{
				let tmpName = 'Zo\u00eb \u0141ukasz \ud83d\ude00 \\u0041 "\u0000"';
				let tmpStore = await fStart();
				tmpStore.set('one', Object.assign(session('one', 1), { Name: tmpName }));
				await fSettled(tmpStore);
				libAssert.ok(/^[\x20-\x7e]+$/.test((await fRow('one')).SessionJSON));
				let tmpNext = await fStart();
				libAssert.strictEqual(tmpNext.get('one').Name, tmpName);
				await tmpNext.flush();
				libAssert.strictEqual(_Pool.count('save'), 1);
			});

			test('a session that cannot be written without it, or as JSON, is in memory only, and the others are saved', async () =>
			{
				let tmpStore = await fStart();
				let tmpLoop = session('loop', 3);
				tmpLoop.Self = tmpLoop;
				tmpStore.set(_ID, Object.assign(session(_ID, 1), { [_ID]: 'as a key' }));
				tmpStore.set('loop', tmpLoop);
				tmpStore.set('two', session('two', 2));
				await fSettled(tmpStore);
				await tmpStore.flush();
				libAssert.deepStrictEqual((await _Pool.table()).map((pRow) => pRow.SessionHash), [hash('two')]);
				libAssert.strictEqual(tmpStore.get(_ID).UserRecord.IDUser, 1);
				libAssert.strictEqual(fLogged('warn').length, 2, 'said once for each, and not again by the flush');
			});

			test('no log line has a session ID or a hash of one, whatever goes wrong', async () =>
			{
				_Pool.trouble = () => ({ Fail: new Error('connection refused') });
				let tmpStore = await fStart();
				tmpStore.set(_ID, session(_ID, 1));
				await tmpStore.flush();
				tmpStore.delete(_ID);
				await pause(60);
				libAssert.ok(_Log.length > 2);
				libAssert.ok(!_Log.join('\n').includes(_ID) && !_Log.join('\n').includes(hash(_ID)));
			});
		});

		suite('Saving', () =>
		{
			test('sign-ins in the same turn go in one statement', async () =>
			{
				let tmpStore = await fStart();
				for (let i = 0; i < 100; i++) { tmpStore.set(`s${i}`, session(`s${i}`, i)); }
				await fSettled(tmpStore);
				libAssert.deepStrictEqual(_Pool.sent.filter((pSent) => pSent.Kind === 'save').map((pSent) => pSent.Count), [100]);
				libAssert.strictEqual((await _Pool.table()).length, 100);
			});

			test('one save runs at a time however slow it is, and takes what came in meanwhile', async () =>
			{
				_Pool.trouble = (pKind) => ((pKind === 'save') ? { Wait: 60 } : undefined);
				let tmpStore = await fStart({ BatchSize: 40 });
				for (let i = 0; i < 100; i++)
				{
					tmpStore.set(`s${i}`, session(`s${i}`, i));
					if ((i % 10) === 0) { await pause(2); }
				}
				await fSettled(tmpStore);
				libAssert.strictEqual(_Pool.mostAtOnce.save, 1);
				libAssert.ok(_Pool.count('save') <= 5, `${_Pool.count('save')} statements for 100 sign-ins`);
				libAssert.strictEqual((await _Pool.table()).length, 100);
			});

			test('a session changed in place is saved by the next flush, and one that did not change is not', async () =>
			{
				let tmpStore = await fStart();
				tmpStore.set('one', session('one', 1));
				tmpStore.set('two', session('two', 2));
				await fSettled(tmpStore);
				await tmpStore.flush();
				libAssert.strictEqual(_Pool.count('save'), 1);
				tmpStore.get('one').UserRecord = { IDUser: 9 };
				await tmpStore.flush();
				libAssert.strictEqual(_Pool.sent.filter((pSent) => pSent.Kind === 'save')[1].Count, 1);
				libAssert.strictEqual(JSON.parse((await fRow('one')).SessionJSON).UserRecord.IDUser, 9);
				await tmpStore.flush();
				libAssert.strictEqual(_Pool.count('save'), 2);
			});

			test('a change made while its save is under way is saved after it', async () =>
			{
				_Pool.trouble = (pKind) => ((pKind === 'save') ? { Wait: 50 } : undefined);
				let tmpStore = await fStart();
				tmpStore.set('one', session('one', 1));
				await until(() => _Pool.count('save') === 1, 'the save to be sent');
				tmpStore.get('one').UserRecord = { IDUser: 9 };
				await tmpStore.flush();
				libAssert.strictEqual(JSON.parse((await fRow('one')).SessionJSON).UserRecord.IDUser, 9);
			});

			test('a save that fails leaves the person signed in and is tried again, and an outage is logged once', async () =>
			{
				_Pool.trouble = (pKind) => ((pKind === 'save') ? { Fail: new Error('connection refused') } : undefined);
				let tmpStore = await fStart();
				tmpStore.set('one', session('one', 1));
				await tmpStore.flush();
				await tmpStore.flush();
				libAssert.strictEqual(tmpStore.get('one').UserRecord.IDUser, 1);
				libAssert.strictEqual(fLogged('error').length, 1);
				_Pool.trouble = null;
				await tmpStore.flush();
				libAssert.strictEqual((await fRow('one')).Revoked, false);
				libAssert.strictEqual(fLogged('info').filter((pLine) => pLine.includes('answering again')).length, 1);
			});

			test('a save that is never answered does not hold up the ones after it', async () =>
			{
				_Pool.trouble = (pKind, pNumber) => (((pKind === 'save') && (pNumber === 1)) ? { Never: true } : undefined);
				let tmpStore = await fStart({ CallTimeoutMS: 80 });
				tmpStore.set('one', session('one', 1));
				await tmpStore._Saving;
				await tmpStore.flush();
				libAssert.strictEqual((await fRow('one')).Revoked, false);
			});

			test('a save given up on that lands later does not undo the newer one', async () =>
			{
				_Pool.trouble = (pKind, pNumber) => (((pKind === 'save') && (pNumber === 1)) ? { Wait: 250 } : undefined);
				let tmpStore = await fStart({ CallTimeoutMS: 80 });
				tmpStore.set('one', session('one', 1));
				await tmpStore._Saving;
				tmpStore.get('one').UserRecord = { IDUser: 9 };
				await tmpStore.flush();
				await pause(300);
				libAssert.strictEqual(JSON.parse((await fRow('one')).SessionJSON).UserRecord.IDUser, 9);
			});

			test('every connection is given back, also one that comes after its statement was given up', async () =>
			{
				let tmpStore = await fStart({ CallTimeoutMS: 60 });
				_Pool.trouble = (pKind) => ((pKind === 'connect') ? { Wait: 150 } : undefined);
				tmpStore.set('one', session('one', 1));
				await tmpStore._Saving;
				libAssert.strictEqual(fLogged('error').length, 1);
				_Pool.trouble = (pKind) => ((pKind === 'save') ? { Never: true } : undefined);
				await tmpStore.flush();
				_Pool.trouble = null;
				await tmpStore.flush();
				await pause(150);
				libAssert.strictEqual(_Pool.out, 0);
				libAssert.strictEqual((await fRow('one')).Revoked, false);
			});

			test('a table dropped while the server runs is made again, with everyone in it', async () =>
			{
				let tmpStore = await fStart();
				['one', 'two', 'three'].forEach((pID, pIndex) => tmpStore.set(pID, session(pID, pIndex + 1)));
				await fSettled(tmpStore);
				await _Pool.drop();
				tmpStore.delete('three');
				await fSettled(tmpStore);
				await tmpStore.flush();
				await fSettled(tmpStore);
				let tmpNext = await fStart();
				libAssert.strictEqual(tmpNext.size, 2);
				libAssert.strictEqual(tmpNext.get('two').UserRecord.IDUser, 2);
				libAssert.strictEqual((await fRow('three')).Revoked, true);
			});

			test('an older save that arrives again changes nothing, before or after a sign-out', async () =>
			{
				let tmpStore = await fStart();
				tmpStore.set('one', session('one', 1));
				await fSettled(tmpStore);
				let tmpOld = _Pool.sent.find((pSent) => pSent.Kind === 'save').Query;
				tmpStore.get('one').UserRecord = { IDUser: 9 };
				await tmpStore.flush();
				libAssert.strictEqual((await _Pool.again(tmpOld)).rows.length, 0);
				libAssert.strictEqual(JSON.parse((await fRow('one')).SessionJSON).UserRecord.IDUser, 9);
				tmpStore.delete('one');
				await fSettled(tmpStore);
				await _Pool.again(tmpOld);
				libAssert.strictEqual((await fRow('one')).Revoked, true);
			});

			test('every statement takes its rows in the order of their hashes, so two at once cannot deadlock', async () =>
			{
				let tmpStore = await fStart();
				await tmpStore.importSessions(Array.from({ length: 30 }, (pNothing, pIndex) => ({ SessionID: `i${pIndex}`, Session: session(`i${pIndex}`, pIndex) })));
				for (let i = 0; i < 30; i++) { tmpStore.set(`s${i}`, session(`s${i}`, i)); }
				await fSettled(tmpStore);
				tmpStore.clear();
				await fSettled(tmpStore);
				['import', 'save', 'end'].forEach((pKind) =>
				{
					let tmpHashes = _Pool.sent.filter((pSent) => (pSent.Kind === pKind) && (pSent.Count > 1)).pop().Query.values[0];
					libAssert.ok(tmpHashes.length >= 30);
					libAssert.deepStrictEqual(tmpHashes, tmpHashes.slice().sort(), pKind);
				});
			});

			test('a clock that went back since the last run does not stop a session being saved', async () =>
			{
				let tmpStore = await fStart();
				tmpStore._Stamp = Date.now() + _DAY;
				tmpStore.set('one', session('one', 1));
				await fSettled(tmpStore);
				let tmpNext = await fStart();
				tmpNext.get('one').UserRecord = { IDUser: 9 };
				await tmpNext.flush();
				libAssert.strictEqual(JSON.parse((await fRow('one')).SessionJSON).UserRecord.IDUser, 9);
			});

			test('stop() saves the last change', async () =>
			{
				let tmpStore = await fStart();
				tmpStore.set('one', session('one', 1));
				await fSettled(tmpStore);
				tmpStore.get('one').UserRecord = { IDUser: 9 };
				await tmpStore.stop();
				libAssert.strictEqual(JSON.parse((await fRow('one')).SessionJSON).UserRecord.IDUser, 9);
			});

			test('stop() during a flush still saves a later change and a new sign-in, and sends a sign-out that had failed', async () =>
			{
				let tmpStore = await fStart({ PurgeIntervalMS: 1, RetryMS: 60000 });
				['one', 'two'].forEach((pID, pIndex) => tmpStore.set(pID, session(pID, pIndex + 1)));
				await fSettled(tmpStore);
				_Pool.trouble = (pKind) => ((pKind === 'end') ? { Fail: new Error('connection refused') } : undefined);
				tmpStore.delete('two');
				await tmpStore._Ending;
				_Pool.trouble = (pKind) => ((pKind === 'purge') ? { Wait: 80 } : undefined);
				await pause(5);
				let tmpPurges = _Pool.count('purge');
				tmpStore.flush();
				await until(() => _Pool.count('purge') > tmpPurges, 'the flush to get to its purge');
				tmpStore.get('one').UserRecord = { IDUser: 9 };
				_Pool.trouble = (pKind) => ((pKind === 'save') ? { Wait: 40 } : undefined);
				tmpStore.set('three', session('three', 3));
				await tmpStore.stop();
				libAssert.strictEqual(JSON.parse((await fRow('one')).SessionJSON).UserRecord.IDUser, 9);
				libAssert.strictEqual((await fRow('two')).Revoked, true);
				libAssert.strictEqual((await fRow('three')).Revoked, false);
				libAssert.strictEqual(_Pool.out, 0);
			});

			test('stop() keeps trying through a short outage', async () =>
			{
				let tmpStore = await fStart();
				['one', 'two'].forEach((pID, pIndex) => tmpStore.set(pID, session(pID, pIndex + 1)));
				await fSettled(tmpStore);
				_Pool.trouble = () => ({ Fail: new Error('connection refused') });
				tmpStore.delete('two');
				tmpStore.get('one').UserRecord = { IDUser: 9 };
				setTimeout(() => { _Pool.trouble = null; }, 100);
				await tmpStore.stop();
				libAssert.strictEqual(JSON.parse((await fRow('one')).SessionJSON).UserRecord.IDUser, 9);
				libAssert.strictEqual((await fRow('two')).Revoked, true);
				libAssert.strictEqual(fLogged('warn').length, 0);
			});

			test('stop() gives up after StopTimeoutMS, says what was left, and nothing is sent after it', async () =>
			{
				let tmpStore = await fStart({ StopTimeoutMS: 100, CallTimeoutMS: 150 });
				['one', 'two'].forEach((pID, pIndex) => tmpStore.set(pID, session(pID, pIndex + 1)));
				await fSettled(tmpStore);
				_Pool.trouble = () => ({ Never: true });
				tmpStore.delete('two');
				tmpStore.get('one').UserRecord = { IDUser: 9 };
				let tmpFlush = tmpStore.flush();
				let tmpStarted = Date.now();
				await tmpStore.stop();
				libAssert.ok((Date.now() - tmpStarted) < 140, `it took ${Date.now() - tmpStarted} ms`);
				libAssert.strictEqual(fLogged('warn').filter((pLine) => pLine.includes('stopped before') && pLine.includes('1 sign-out(s)')).length, 1);
				await tmpFlush;
				_Pool.trouble = null;
				let tmpSent = _Pool.sent.length;
				await pause(100);
				libAssert.strictEqual(_Pool.sent.length, tmpSent);
			});

			test('the timer saves without being asked', async () =>
			{
				let tmpStore = await fStart({ SaveIntervalMS: 30 });
				tmpStore.set('one', session('one', 1));
				await fSettled(tmpStore);
				tmpStore.get('one').UserRecord = { IDUser: 9 };
				await until(async () => JSON.parse((await fRow('one')).SessionJSON).UserRecord.IDUser === 9, 'the timer to save the change');
			});
		});

		suite('Signing out', () =>
		{
			let fConfirm = (pStore, pSessionID) => new Promise((fResolve) => pStore.confirmDelete(pSessionID, fResolve));

			test('a sign-out holds through a restart, and leaves nothing of the session in the row', async () =>
			{
				let tmpStore = await fStart();
				tmpStore.set('one', session('one', 1));
				await fSettled(tmpStore);
				tmpStore.delete('one');
				libAssert.strictEqual(tmpStore.get('one'), undefined);
				libAssert.strictEqual(await fConfirm(tmpStore, 'one'), null);
				libAssert.strictEqual((await fRow('one')).Revoked, true);
				libAssert.strictEqual((await fRow('one')).SessionJSON, '');
				libAssert.strictEqual((await fStart()).get('one'), undefined);
			});

			test('a sign-out that overtakes the save of its sign-in still holds', async () =>
			{
				_Pool.trouble = (pKind) => ((pKind === 'save') ? { Wait: 120 } : undefined);
				let tmpStore = await fStart();
				tmpStore.set('one', session('one', 1));
				await until(() => _Pool.count('save') === 1, 'the save to be sent');
				tmpStore.delete('one');
				libAssert.strictEqual(await fConfirm(tmpStore, 'one'), null);
				libAssert.strictEqual((await fRow('one')).Revoked, true, 'it did not wait for the save');
				await fSettled(tmpStore);
				await pause(150);
				libAssert.strictEqual((await fRow('one')).Revoked, true);
				libAssert.strictEqual((await fStart()).get('one'), undefined);
			});

			test('a sign-out that fails is tried again by itself until it lands', async () =>
			{
				let tmpStore = await fStart();
				tmpStore.set('one', session('one', 1));
				await fSettled(tmpStore);
				_Pool.trouble = (pKind, pNumber) => (((pKind === 'end') && (pNumber < 4)) ? { Fail: new Error('connection refused') } : undefined);
				tmpStore.delete('one');
				libAssert.strictEqual(await fConfirm(tmpStore, 'one'), null);
				libAssert.strictEqual(_Pool.count('end'), 4);
				libAssert.strictEqual(fLogged('error').length, 1);
				libAssert.strictEqual((await fRow('one')).Revoked, true);
			});

			test('confirmDelete gives up waiting with an error, and the sign-out still lands', async () =>
			{
				let tmpStore = await fStart({ ConfirmTimeoutMS: 80 });
				tmpStore.set('one', session('one', 1));
				await fSettled(tmpStore);
				_Pool.trouble = (pKind) => ((pKind === 'end') ? { Fail: new Error('connection refused') } : undefined);
				tmpStore.delete('one');
				let tmpError = await fConfirm(tmpStore, 'one');
				libAssert.ok(tmpError instanceof Error);
				libAssert.strictEqual((await fRow('one')).Revoked, false);
				_Pool.trouble = null;
				await until(async () => (await fRow('one')).Revoked, 'the sign-out to land');
			});

			test('confirmDelete answers everyone who asks, and at once when nothing is waiting', async () =>
			{
				_Pool.trouble = (pKind) => ((pKind === 'end') ? { Wait: 40 } : undefined);
				let tmpStore = await fStart();
				tmpStore.set('one', session('one', 1));
				tmpStore.delete('one');
				libAssert.deepStrictEqual(await Promise.all([fConfirm(tmpStore, 'one'), fConfirm(tmpStore, 'one'), fConfirm(tmpStore, 'other')]), [null, null, null]);
				libAssert.strictEqual(tmpStore._Waiting.size, 0);
			});

			test('a row marked Revoked by hand ends its session the next time it is used, with no restart', async () =>
			{
				let tmpStore = await fStart();
				['one', 'two'].forEach((pID, pIndex) => tmpStore.set(pID, session(pID, pIndex + 1)));
				await fSettled(tmpStore);
				await _Pool.revoke(hash('one'));
				['one', 'two'].forEach((pID) => { tmpStore.get(pID).LastAccess++; });
				await tmpStore.flush();
				libAssert.strictEqual(tmpStore.get('one'), undefined);
				libAssert.strictEqual(tmpStore.get('two').UserRecord.IDUser, 2);
				tmpStore.set('one', session('one', 1));
				libAssert.strictEqual(tmpStore.get('one'), undefined);
				libAssert.strictEqual((await fRow('one')).Revoked, true);
				libAssert.strictEqual(_Pool.count('revoked'), 1);
			});

			test('a row marked Revoked by hand still counts after days, if its session was in use', async () =>
			{
				let tmpStore = await fStart({ PurgeIntervalMS: 1 });
				tmpStore.set('one', session('one', 1));
				await fSettled(tmpStore);
				await _Pool.revoke(hash('one'));
				let tmpNow = Date.now;
				try
				{
					for (let tmpHour = 1; tmpHour < 60; tmpHour++)
					{
						Date.now = () => tmpNow() + (tmpHour * 3600000);
						if (tmpStore.get('one')) { tmpStore.get('one').LastAccess = Date.now(); }
						await tmpStore.flush();
					}
					libAssert.strictEqual(tmpStore.size, 0);
					libAssert.strictEqual((await fStart()).size, 0);
				}
				finally
				{
					Date.now = tmpNow;
				}
			});

			test('sign-outs made together go in one statement, and clear() signs everyone out', async () =>
			{
				let tmpStore = await fStart();
				for (let i = 0; i < 50; i++) { tmpStore.set(`s${i}`, session(`s${i}`, i)); }
				await fSettled(tmpStore);
				tmpStore.clear();
				libAssert.strictEqual(tmpStore.size, 0);
				await fSettled(tmpStore);
				libAssert.ok(_Pool.count('end') <= 2);
				libAssert.strictEqual((await fStart()).size, 0);
			});
		});

		suite('Sessions past their window', () =>
		{
			let fAge = (pSession, pMS) => { pSession.CreatedAt -= pMS; pSession.LastAccess -= pMS; };

			test('are dropped while the server runs, and their rows deleted', async () =>
			{
				let tmpStore = await fStart();
				tmpStore.set('old', session('old', 1));
				tmpStore.set('new', session('new', 2));
				await fSettled(tmpStore);
				// Saved an hour before the end of its window, then left alone past it.
				fAge(tmpStore.get('old'), _DAY - 3600000);
				await tmpStore.flush();
				tmpStore._LastPurge = 0;
				tmpStore.fable.OratorAuthentication.sessionTTL = _DAY - 7200000;
				await tmpStore.flush();
				libAssert.strictEqual(tmpStore.size, 1);
				libAssert.deepStrictEqual((await _Pool.table()).map((pRow) => pRow.SessionHash), [hash('new')]);
			});

			test('are not loaded by a restart', async () =>
			{
				let tmpStore = await fStart({}, { sessionTTL: 10 * _DAY });
				tmpStore.set('old', session('old', 1, 2 * _DAY));
				tmpStore.set('new', session('new', 2));
				await fSettled(tmpStore);
				let tmpNext = await fStart();
				libAssert.strictEqual(tmpNext.get('old'), undefined);
				libAssert.strictEqual(tmpNext.get('new').UserRecord.IDUser, 2);
			});

			test('go by LastAccess when the window slides and by CreatedAt when it does not', async () =>
			{
				let tmpInUse = Object.assign(session('one', 1, 2 * _DAY), { LastAccess: Date.now() });
				let tmpSliding = await fStart({}, { slidingSession: true });
				tmpSliding.set('one', Object.assign({}, tmpInUse));
				await fSettled(tmpSliding);
				await tmpSliding.flush();
				libAssert.strictEqual(tmpSliding.size, 1);
				libAssert.strictEqual((await fStart({}, { slidingSession: true })).size, 1);
				libAssert.strictEqual((await fStart({}, { slidingSession: false })).size, 0);
				let tmpFixed = await fStart({ PurgeIntervalMS: 1 }, { slidingSession: false });
				tmpFixed.set('one', Object.assign({}, tmpInUse));
				await tmpFixed.flush();
				libAssert.strictEqual(tmpFixed.size, 0);
				libAssert.strictEqual((await _Pool.table()).length, 0);
			});

			test('a window given as text, as an environment variable is, counts as its number', async () =>
			{
				let tmpStore = await fStart({}, { sessionTTL: String(_DAY) });
				tmpStore.set('old', session('old', 1, 2 * _DAY));
				tmpStore.set('new', session('new', 2));
				await fSettled(tmpStore);
				libAssert.strictEqual((await fStart({}, { sessionTTL: String(_DAY) })).size, 1);
				await tmpStore.flush();
				libAssert.strictEqual(tmpStore.size, 1);
			});

			test('a window with no end loads, keeps and purges like any other', async () =>
			{
				for (let tmpTTL of [Infinity, Number.MAX_VALUE])
				{
					let tmpStore = await fStart({ PurgeIntervalMS: 1 }, { sessionTTL: tmpTTL });
					tmpStore.set('one', session('one', 1, 1000 * _DAY));
					await fSettled(tmpStore);
					await pause(3);
					await tmpStore.flush();
					libAssert.strictEqual(tmpStore.size, 1);
					libAssert.strictEqual((await fStart({}, { sessionTTL: tmpTTL })).size, 1);
				}
				libAssert.strictEqual(fLogged('error').length, 0);
			});

			test('the row of an ended session stays for as long as the session could have lasted', async () =>
			{
				let tmpOld = [{ SessionID: 'one', Session: session('one', 1) }];
				let tmpStore = await fStart({ PurgeIntervalMS: 1 }, { sessionTTL: 7 * _DAY });
				await tmpStore.importSessions(tmpOld);
				let tmpNow = Date.now;
				try
				{
					tmpStore.delete('one');
					await fSettled(tmpStore);
					Date.now = () => tmpNow() + (3 * _DAY);
					await tmpStore.flush();
					let tmpNext = await fStart({}, { sessionTTL: 7 * _DAY });
					libAssert.strictEqual(await tmpNext.importSessions(tmpOld), 0);
					libAssert.strictEqual(tmpNext.size, 0);
					Date.now = () => tmpNow() + (8 * _DAY);
					await tmpStore.flush();
				}
				finally
				{
					Date.now = tmpNow;
				}
				libAssert.strictEqual((await _Pool.table()).length, 0);
			});

			test('MaxAgeMS ends a session that is still in use', async () =>
			{
				let tmpStore = await fStart({ MaxAgeMS: 30 * _DAY });
				tmpStore.set('one', Object.assign(session('one', 1, 29 * _DAY), { LastAccess: Date.now() }));
				await fSettled(tmpStore);
				libAssert.strictEqual(tmpStore.get('one').UserRecord.IDUser, 1);
				fAge(tmpStore.get('one'), 2 * _DAY);
				libAssert.strictEqual(tmpStore.get('one'), undefined);
				await fSettled(tmpStore);
				libAssert.strictEqual((await fRow('one')).Revoked, true);
			});

			test('nothing is dropped without a window to go by', async () =>
			{
				let tmpStore = await fStart({}, { sessionTTL: undefined });
				tmpStore.set('one', session('one', 1, 1000 * _DAY));
				tmpStore.set('two', { UserRecord: { IDUser: 2 } });
				await tmpStore.flush();
				libAssert.strictEqual(tmpStore.size, 2);
				libAssert.strictEqual((await fStart({}, { sessionTTL: undefined })).size, 2);
			});

			test('an ended session is forgotten after a day, in memory and in the table', async () =>
			{
				let tmpStore = await fStart();
				tmpStore.set('one', session('one', 1));
				tmpStore.set('two', session('two', 2));
				await fSettled(tmpStore);
				let tmpNow = Date.now;
				try
				{
					Date.now = () => tmpNow() - (2 * _DAY);
					tmpStore._Stamp = 0;
					tmpStore.delete('one');
					await fSettled(tmpStore);
				}
				finally
				{
					Date.now = tmpNow;
				}
				tmpStore.delete('two');
				await fSettled(tmpStore);
				await tmpStore.flush();
				libAssert.deepStrictEqual((await _Pool.table()).map((pRow) => pRow.SessionHash), [hash('two')]);
				libAssert.deepStrictEqual(Array.from(tmpStore._Ended.keys()), [hash('two')]);
			});
		});

		suite('Starting', () =>
		{
			test('with PostgreSQL down, it starts empty and loads the sessions once it can', async () =>
			{
				let tmpStore = await fStart();
				['one', 'two', 'three'].forEach((pID, pIndex) => tmpStore.set(pID, session(pID, pIndex + 1)));
				await fSettled(tmpStore);
				_Pool.trouble = () => ({ Fail: new Error('connection refused') });
				let tmpNext = await fStart();
				libAssert.strictEqual(tmpNext.size, 0);
				libAssert.strictEqual(fLogged('error').length, 1);
				let tmpMine = session('three', 33);
				tmpNext.set('three', tmpMine);
				tmpNext.delete('two');
				_Pool.trouble = null;
				await tmpNext.flush();
				await fSettled(tmpNext);
				libAssert.strictEqual(tmpNext.get('one').UserRecord.IDUser, 1);
				libAssert.strictEqual(tmpNext.get('two'), undefined, 'signed out while it was down');
				libAssert.strictEqual(tmpNext.get('three'), tmpMine);
			});

			test('a session signed out while the sessions are being loaded is not brought back', async () =>
			{
				let tmpStore = await fStart();
				tmpStore.set('one', session('one', 1));
				await fSettled(tmpStore);
				_Pool.trouble = (pKind) => ((pKind === 'read') ? { After: true, Wait: 80 } : undefined);
				let tmpNext = fMake();
				let tmpStarting = tmpNext.start();
				tmpNext.delete('one');
				await tmpStarting;
				libAssert.strictEqual(tmpNext.get('one'), undefined);
			});

			test('without a connection pool, sessions are in memory only and a sign-out is confirmed', async () =>
			{
				let tmpStore = fMake({ Pool: null });
				tmpStore.set('early', session('early', 1));
				await tmpStore.start();
				libAssert.strictEqual(fLogged('warn').length, 1);
				tmpStore.set('one', session('one', 1));
				tmpStore.set('old', session('old', 2, 2 * _DAY));
				await tmpStore.flush();
				libAssert.strictEqual(tmpStore.size, 2);
				tmpStore.delete('one');
				libAssert.strictEqual(await new Promise((fResolve) => tmpStore.confirmDelete('one', fResolve)), null);
				libAssert.strictEqual(tmpStore.size, 1);
				libAssert.strictEqual(tmpStore._ToSave.size + tmpStore._ToEnd.size, 0);
			});

			test('started again with a pool after it had none, it saves', async () =>
			{
				let tmpStore = fMake({ Pool: null });
				await tmpStore.start();
				tmpStore.set('one', session('one', 1));
				await tmpStore.stop();
				tmpStore._Config.Pool = _Pool;
				await tmpStore.start();
				await tmpStore.flush();
				libAssert.strictEqual((await fRow('one')).Revoked, false);
				tmpStore.delete('one');
				await fSettled(tmpStore);
				libAssert.strictEqual((await fRow('one')).Revoked, true);
			});

			test('a session set before start() is saved by it', async () =>
			{
				let tmpStore = fMake();
				tmpStore.set('one', session('one', 1));
				await pause(20);
				libAssert.strictEqual(_Pool.sent.length, 0);
				await tmpStore.start();
				await fSettled(tmpStore);
				libAssert.strictEqual((await fRow('one')).Revoked, false);
			});

			test('two servers can make the table at the same moment', async () =>
			{
				let tmpStores = await Promise.all([1, 2, 3, 4, 5, 6].map(() => fStart()));
				libAssert.strictEqual(fLogged('error').length, 0);
				tmpStores[0].set('one', session('one', 1));
				await fSettled(tmpStores[0]);
				libAssert.strictEqual((await _Pool.table()).length, 1);
			});

			test('a setting that makes no sense stops it with the reason', () =>
			{
				[{ Table: 'no"good' }, { Table: '' }, { SaveIntervalMS: 0 }, { BatchSize: 1.5 }, { MaxAgeMS: -1 }, { RetryMS: '5' }].forEach((pOptions) =>
				{
					libAssert.throws(() => fMake(pOptions), new RegExp(`OratorSessionStore: ${Object.keys(pOptions)[0]}`));
				});
			});

			test('settings come from fable.settings.OratorSessionStore too, and options win', () =>
			{
				let tmpFable = new libFable({ Product: 'OratorSessionStoreTests', LogStreams: [{ level: 'fatal' }], OratorSessionStore: { Table: 'FromSettings', BatchSize: 7 } });
				let tmpStore = new libOratorSessionStore(tmpFable, { BatchSize: 9 });
				libAssert.strictEqual(tmpStore._Table, '"FromSettings"');
				libAssert.strictEqual(tmpStore._Config.BatchSize, 9);
				libAssert.strictEqual(tmpStore._Config.RetryMS, 1000);
			});
		});

		suite('Taking over another store\'s sessions', () =>
		{
			test('by ID or by hash, without the ones past their window, and they are held and saved', async () =>
			{
				let tmpStore = await fStart({ BatchSize: 2 });
				let tmpByHash = session('hashed', 2);
				delete tmpByHash.SessionID;
				let tmpImported = await tmpStore.importSessions([
					{ SessionID: 'raw', Session: session('raw', 1) },
					{ SessionHash: hash('hashed').toUpperCase(), Session: tmpByHash },
					{ SessionID: 'third', Session: Object.assign(session('third', 3), { Copy: 'third' }) },
					{ SessionID: 'old', Session: session('old', 4, 2 * _DAY) },
					{ SessionHash: 'not a hash', Session: session('bad', 5) },
					{ Session: session('nobody', 6) },
					{ SessionID: 'empty', Session: null }]);
				libAssert.strictEqual(tmpImported, 3);
				libAssert.ok(fLogged('warn')[0].includes(' 2 session(s) could not be taken over'));
				libAssert.strictEqual(tmpStore.size, 3);
				libAssert.strictEqual(tmpStore.get('raw').UserRecord.IDUser, 1);
				libAssert.strictEqual(tmpStore.get('hashed').SessionID, 'hashed');
				libAssert.ok(!JSON.stringify(await _Pool.table()).includes('third'));
				libAssert.strictEqual((await fStart()).size, 3);
			});

			test('done again, it brings back nobody who has signed out since', async () =>
			{
				let tmpOld = [{ SessionID: 'one', Session: session('one', 1) }, { SessionID: 'two', Session: session('two', 2) }];
				let tmpStore = await fStart();
				await tmpStore.importSessions(tmpOld);
				tmpStore.delete('one');
				await fSettled(tmpStore);
				let tmpNext = await fStart();
				libAssert.strictEqual(await tmpNext.importSessions(tmpOld), 0);
				libAssert.strictEqual(tmpNext.get('one'), undefined);
				libAssert.strictEqual(tmpNext.get('two').UserRecord.IDUser, 2);
			});

			test('a sign-out after an import that failed holds when the import is done again', async () =>
			{
				let tmpOld = [{ SessionID: 'one', Session: session('one', 1) }, { SessionID: 'two', Session: session('two', 2) }];
				let tmpStore = await fStart();
				_Pool.trouble = (pKind) => ((pKind === 'import') ? { Fail: new Error('connection refused') } : undefined);
				await libAssert.rejects(tmpStore.importSessions(tmpOld));
				_Pool.trouble = null;
				await tmpStore.flush();
				tmpStore.delete('one');
				libAssert.strictEqual(await new Promise((fResolve) => tmpStore.confirmDelete('one', fResolve)), null);
				let tmpNext = await fStart();
				libAssert.strictEqual(await tmpNext.importSessions(tmpOld), 1);
				libAssert.strictEqual(tmpNext.get('one'), undefined);
				libAssert.strictEqual(tmpNext.get('two').UserRecord.IDUser, 2);
				tmpNext.delete('made up');
				libAssert.strictEqual(tmpNext._ToEnd.size, 0);
			});

			test('it takes a function that reads the old sessions, and failing to read them counts as a failed import', async () =>
			{
				let tmpStore = await fStart();
				await libAssert.rejects(tmpStore.importSessions(async () => { throw new Error('no answer'); }), /no answer/);
				await tmpStore.flush();
				tmpStore.delete('one');
				await fSettled(tmpStore);
				libAssert.strictEqual((await fRow('one')).Revoked, true);
				let tmpRead = async () => [{ SessionID: 'one', Session: session('one', 1) }, { SessionID: 'two', Session: session('two', 2) }];
				libAssert.strictEqual(await tmpStore.importSessions(tmpRead), 1);
				libAssert.strictEqual(tmpStore.get('one'), undefined);
				libAssert.strictEqual(tmpStore.get('two').UserRecord.IDUser, 2);
			});

			test('an import with nothing in it sends nothing', async () =>
			{
				let tmpStore = await fStart();
				let tmpSent = _Pool.sent.length;
				libAssert.strictEqual(await tmpStore.importSessions([]), 0);
				libAssert.strictEqual(_Pool.sent.length, tmpSent);
			});

			test('sessions that reached the table in an import that failed are held from the next flush', async () =>
			{
				let tmpStore = await fStart();
				_Pool.trouble = (pKind) => ((pKind === 'read') ? { Fail: new Error('connection refused') } : undefined);
				await libAssert.rejects(tmpStore.importSessions([{ SessionID: 'one', Session: session('one', 1) }]));
				libAssert.strictEqual(tmpStore.size, 0);
				_Pool.trouble = null;
				await tmpStore.flush();
				libAssert.strictEqual(tmpStore.get('one').UserRecord.IDUser, 1);
			});

			test('it rejects when PostgreSQL does not take them, or the store has not started', async () =>
			{
				let tmpOld = [{ SessionID: 'one', Session: session('one', 1) }];
				await libAssert.rejects(fMake().importSessions(tmpOld), /started store/);
				let tmpStore = await fStart();
				_Pool.trouble = (pKind) => ((pKind === 'import') ? { Fail: new Error('connection refused') } : undefined);
				await libAssert.rejects(tmpStore.importSessions(tmpOld), /connection refused/);
			});
		});

		if (pDatabase.URL)
		{
			suite('What only PostgreSQL can show', () =>
			{
				let fBackends = async (pWhere) => Number((await _RealPool.query(`SELECT count(*) AS "Count" FROM pg_stat_activity WHERE application_name = '${_Schema}' AND pid <> pg_backend_pid() AND ${pWhere}`)).rows[0].Count);

				test('it has connections of its own, so it saves while the app has none left', async () =>
				{
					const libPG = require('pg');
					let tmpAppPool = new libPG.Pool({ connectionString: pDatabase.URL, options: `-c search_path=${_Schema}`, max: 1 });
					let tmpTaken = await tmpAppPool.connect();
					let tmpStore = await fStart({ Pool: tmpAppPool });
					try
					{
						tmpStore.set('one', session('one', 1));
						await fSettled(tmpStore);
						tmpStore.delete('one');
						libAssert.strictEqual(await new Promise((fResolve) => tmpStore.confirmDelete('one', fResolve)), null);
						libAssert.strictEqual((await fRow('one')).Revoked, true);
						libAssert.strictEqual(tmpAppPool.totalCount, 1);
					}
					finally
					{
						tmpTaken.release();
						await tmpStore.stop();
						await tmpAppPool.end();
					}
					libAssert.strictEqual(tmpStore._Pool, null);
				});

				test('it uses the settings of Meadow\'s pool, and outlives PostgreSQL closing its connections', async () =>
				{
					let tmpStore = fMake({ Pool: null });
					tmpStore.fable.MeadowPostgreSQLProvider = { pool: _RealPool };
					await tmpStore.start();
					let tmpWarnings = [];
					let fWarning = (pWarning) => tmpWarnings.push(pWarning.name);
					process.on('warning', fWarning);
					for (let i = 0; i < 15; i++)
					{
						tmpStore.set(`s${i}`, session(`s${i}`, i));
						await tmpStore._Saving;
					}
					// As a restart of PostgreSQL does to every idle connection.
					let tmpClosed = await _RealPool.query(`SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE application_name = '${_Schema}' AND pid <> pg_backend_pid() AND state = 'idle' AND query = 'COMMIT'`);
					libAssert.ok(tmpClosed.rowCount >= 1);
					await until(() => fLogged('error').length === 1, 'the store to hear of it');
					tmpStore.set('after', session('after', 99));
					await fSettled(tmpStore);
					libAssert.strictEqual((await fRow('after')).Revoked, false);
					process.removeListener('warning', fWarning);
					libAssert.deepStrictEqual(tmpWarnings, []);
				});

				test('a row someone else has locked does not pile up connections, or hold up another person\'s sign-out', async () =>
				{
					let tmpStore = await fStart({ Pool: _RealPool, CallTimeoutMS: 400 });
					for (let i = 0; i < 40; i++) { tmpStore.set(`s${i}`, session(`s${i}`, i)); }
					await fSettled(tmpStore);
					let tmpLock = await _RealPool.connect();
					try
					{
						await tmpLock.query('BEGIN');
						await tmpLock.query('SELECT 1 FROM "OratorSession" WHERE "SessionHash" = $1 FOR UPDATE', [hash('s7')]);
						for (let i = 0; i < 5; i++)
						{
							tmpStore.forEach((pSession) => { pSession.LastAccess++; });
							await tmpStore.flush();
							libAssert.ok((await fBackends(`wait_event_type = 'Lock'`)) <= 1);
						}
						tmpStore.forEach((pSession) => { pSession.LastAccess++; });
						let tmpFlush = tmpStore.flush();
						await until(() => fBackends(`wait_event_type = 'Lock'`), 'the save to wait for the lock');
						tmpStore.delete('s3');
						libAssert.strictEqual(await new Promise((fResolve) => tmpStore.confirmDelete('s3', fResolve)), null);
						await tmpFlush;
					}
					finally
					{
						await tmpLock.query('ROLLBACK');
						tmpLock.release();
					}
					await tmpStore.flush();
					libAssert.strictEqual((await _RealPool.query('SELECT count(*) AS "Count" FROM "OratorSession" WHERE NOT "Revoked"')).rows[0].Count, '39');
					await until(async () => (await fBackends(`state <> 'idle'`)) === 0, 'PostgreSQL to have nothing left running');
				});

				// A proxy in front of the database. fConnection(pSocket, pDatabase) sees each connection first: true leaves it
				// unanswered. Resolves { Pool, close }.
				let fProxy = async (fConnection) =>
				{
					const libNet = require('net');
					const libPG = require('pg');
					let tmpURL = new URL(pDatabase.URL);
					// Read before the URL is pointed at the proxy, or the proxy would connect to itself without end.
					let tmpDatabaseAddress = { host: tmpURL.hostname, port: Number(tmpURL.port) || 5432 };
					let tmpSockets = [];
					let tmpProxy = libNet.createServer((pSocket) =>
					{
						let tmpDatabase = libNet.connect(tmpDatabaseAddress);
						[pSocket, tmpDatabase].forEach((pOne) =>
						{
							tmpSockets.push(pOne);
							pOne.on('error', () => {});
						});
						if (fConnection(pSocket, tmpDatabase)) { return; }
						pSocket.pipe(tmpDatabase).pipe(pSocket);
					});
					await new Promise((fResolve) => tmpProxy.listen(0, '127.0.0.1', fResolve));
					tmpURL.hostname = '127.0.0.1';
					tmpURL.port = tmpProxy.address().port;
					let tmpPool = new libPG.Pool({ connectionString: tmpURL.href, options: `-c search_path=${_Schema}` });
					return {
						Pool: tmpPool,
						close: async () =>
						{
							await tmpPool.end();
							tmpSockets.forEach((pSocket) => pSocket.destroy());
							tmpProxy.close();
						}
					};
				};

				test('it recovers from connections that are accepted and never answered', async () =>
				{
					let tmpSilent = true;
					let tmpProxy = await fProxy(() => tmpSilent);
					let tmpStore = fMake({ Pool: tmpProxy.Pool, CallTimeoutMS: 100 });
					try
					{
						await tmpStore.start();
						for (let i = 0; i < 5; i++) { await tmpStore.flush(); }
						tmpStore.set('one', session('one', 1));
						await tmpStore.flush();
						// The connections made so far stay dead. Only new ones work.
						tmpSilent = false;
						await tmpStore.flush();
						await fSettled(tmpStore);
						libAssert.strictEqual((await fRow('one')).Revoked, false);
					}
					finally
					{
						await tmpStore.stop();
						await tmpProxy.close();
					}
				});

				test('it outlives PostgreSQL shutting down at the moment a connection is ready', async () =>
				{
					let fField = (pText) => Buffer.from(`${pText}\0`);
					let tmpBody = Buffer.concat([fField('SFATAL'), fField('VFATAL'), fField('C57P01'), fField('Mterminating connection due to administrator command'), Buffer.from([0])]);
					let tmpShutdown = Buffer.concat([Buffer.from('E'), Buffer.alloc(4), tmpBody]);
					tmpShutdown.writeInt32BE(tmpBody.length + 4, 1);
					let tmpReady = Buffer.from([0x5a, 0, 0, 0, 5, 0x49]);
					let tmpCut = 0;
					let tmpProxy = await fProxy((pSocket, pDatabaseSocket) =>
					{
						if (tmpCut > 2) { return false; }
						tmpCut++;
						pSocket.pipe(pDatabaseSocket);
						// The message goes in the same packet as "ready for a query", so both are read in one go.
						pDatabaseSocket.on('data', (pData) => (pData.subarray(-6).equals(tmpReady) ? pSocket.end(Buffer.concat([pData, tmpShutdown])) : pSocket.write(pData)));
						return true;
					});
					let tmpStore = fMake({ Pool: tmpProxy.Pool });
					try
					{
						await tmpStore.start();
						tmpStore.set('one', session('one', 1));
						for (let i = 0; (i < 10) && (tmpStore._ToSave.size || tmpStore._Saving); i++) { await tmpStore.flush(); }
						libAssert.strictEqual(tmpCut, 3);
						libAssert.strictEqual((await fRow('one')).Revoked, false);
					}
					finally
					{
						await tmpStore.stop();
						await tmpProxy.close();
					}
				});

				test('saves and sign-outs of the same sessions at the same time do not deadlock', async () =>
				{
					let tmpStore = await fStart();
					for (let i = 0; i < 200; i++) { tmpStore.set(`s${i}`, session(`s${i}`, i)); }
					await fSettled(tmpStore);
					for (let tmpRound = 0; tmpRound < 10; tmpRound++)
					{
						tmpStore.forEach((pSession) => { pSession.LastAccess++; });
						let tmpFlush = tmpStore.flush();
						await until(() => tmpStore._Saving || !tmpStore._Flushing, 'the save to start');
						for (let i = tmpRound; i < 200; i += 20) { tmpStore.delete(`s${199 - i}`); }
						await tmpFlush;
					}
					await fSettled(tmpStore);
					libAssert.strictEqual(fLogged('error').length, 0);
					libAssert.strictEqual((await _Pool.table()).filter((pRow) => !pRow.Revoked).length, tmpStore.size);
				});

				test('a role that may use the table but not make one can run the store', async () =>
				{
					const libPG = require('pg');
					let tmpRole = `${_Schema}_role`;
					await fStart();
					await _RealPool.query(`CREATE ROLE ${tmpRole} LOGIN; GRANT USAGE ON SCHEMA ${_Schema} TO ${tmpRole}; GRANT SELECT, INSERT, UPDATE, DELETE ON "OratorSession" TO ${tmpRole}`);
					let tmpURL = new URL(pDatabase.URL);
					tmpURL.username = tmpRole;
					let tmpPool = new libPG.Pool({ connectionString: tmpURL.href, options: `-c search_path=${_Schema}` });
					try
					{
						let tmpStore = await fStart({ Pool: tmpPool });
						tmpStore.set('one', session('one', 1));
						await fSettled(tmpStore);
						await tmpStore.flush();
						tmpStore.delete('one');
						await fSettled(tmpStore);
						libAssert.strictEqual(fLogged('error').length, 0);
						libAssert.strictEqual((await fRow('one')).Revoked, true);
						await tmpStore.stop();
					}
					finally
					{
						await tmpPool.end();
						await _RealPool.query(`DROP OWNED BY ${tmpRole}; DROP ROLE ${tmpRole}`);
					}
				});
			});
		}
	});
});
