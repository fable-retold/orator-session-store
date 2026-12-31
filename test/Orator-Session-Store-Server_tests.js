/**
 * The store behind a real Orator server and orator-authentication, over HTTP: sign in, restart, sign out, restart.
 */

const libAssert = require('assert');

const libFable = require('fable');
const libOrator = require('orator');
const libOratorServiceServerRestify = require('orator-serviceserver-restify');
const libOratorAuthentication = require('orator-authentication');

const libOratorSessionStore = require('../source/Orator-Session-Store.js');
const libTestPool = require('./Test-Pool.js');

const _PORT = 18461;

suite('Orator Session Store, behind a server', () =>
{
	let _Pool = null;
	let _Server = null;

	let fStart = async (pOptions) =>
	{
		let tmpFable = new libFable({ Product: 'OratorSessionStoreServerTests', APIServerPort: _PORT, LogStreams: [{ level: 'fatal' }] });
		tmpFable.serviceManager.addServiceType('OratorServiceServer', libOratorServiceServerRestify);
		tmpFable.serviceManager.addServiceType('Orator', libOrator);
		tmpFable.serviceManager.addServiceType('OratorAuthentication', libOratorAuthentication);
		tmpFable.serviceManager.addServiceType('OratorSessionStore', libOratorSessionStore);
		tmpFable.serviceManager.instantiateServiceProvider('Orator');
		tmpFable.serviceManager.instantiateServiceProvider('OratorAuthentication');
		tmpFable.serviceManager.instantiateServiceProvider('OratorSessionStore', Object.assign({ Pool: _Pool }, pOptions));
		libAssert.strictEqual(tmpFable.OratorAuthentication.setSessionStore(tmpFable.OratorSessionStore), true);
		await tmpFable.OratorSessionStore.start();
		tmpFable.OratorAuthentication.setAuthenticator((pUsername, pPassword, fCallback) => fCallback(null, (pPassword === 'right') ? { IDUser: 7, LoginID: pUsername } : null));
		await new Promise((fResolve, fReject) => tmpFable.Orator.startService((pError) => (pError ? fReject(pError) : fResolve())));
		tmpFable.OratorAuthentication.connectRoutes();
		_Server = tmpFable;
		return tmpFable;
	};
	let fStop = async () =>
	{
		if (!_Server) { return; }
		let tmpServer = _Server;
		_Server = null;
		await new Promise((fResolve) => tmpServer.Orator.stopService(fResolve));
		await tmpServer.OratorSessionStore.stop();
	};
	let fGet = async (pPath, pCookie) =>
	{
		let tmpResponse = await fetch(`http://127.0.0.1:${_PORT}/1.0/${pPath}`, { headers: Object.assign({ Connection: 'close' }, pCookie ? { Cookie: pCookie } : {}) });
		return { Cookie: (tmpResponse.headers.get('set-cookie') || '').split(';')[0], Body: await tmpResponse.json() };
	};

	setup(() => { _Pool = new libTestPool(); });
	teardown(fStop);

	test('a person stays signed in through a restart, and once signed out stays signed out through one', async () =>
	{
		await fStart();
		let tmpSignIn = await fGet('Authenticate/pat/right');
		libAssert.strictEqual(tmpSignIn.Body.LoggedIn, true);
		libAssert.strictEqual((await fGet('Authenticate/pat/wrong')).Body.LoggedIn, false);
		await fStop();

		await fStart();
		let tmpCheck = await fGet('CheckSession', tmpSignIn.Cookie);
		libAssert.strictEqual(tmpCheck.Body.LoggedIn, true);
		libAssert.strictEqual(tmpCheck.Body.UserRecord.LoginID, 'pat');
		libAssert.strictEqual((await fGet('Deauthenticate', tmpSignIn.Cookie)).Body.LoggedIn, false);
		// Killed right after the answer: no stop(), nothing gets to finish.
		let tmpRows = await _Pool.table();
		libAssert.strictEqual(tmpRows.length, 1);
		libAssert.strictEqual(tmpRows[0].Revoked, true);
		await fStop();

		await fStart();
		libAssert.strictEqual((await fGet('CheckSession', tmpSignIn.Cookie)).Body.LoggedIn, false);
	});

	test('a sign-in does not wait for PostgreSQL, and a sign-out does', async () =>
	{
		await fStart();
		_Pool.trouble = () => ({ Wait: 400 });
		let tmpStarted = Date.now();
		let tmpSignIn = await fGet('Authenticate/pat/right');
		libAssert.strictEqual((await fGet('CheckSession', tmpSignIn.Cookie)).Body.LoggedIn, true);
		libAssert.ok((Date.now() - tmpStarted) < 300, `signing in took ${Date.now() - tmpStarted} ms`);
		tmpStarted = Date.now();
		await fGet('Deauthenticate', tmpSignIn.Cookie);
		libAssert.ok((Date.now() - tmpStarted) >= 390, `signing out took ${Date.now() - tmpStarted} ms`);
	});

	test('a sign-out made before the saved sessions could be loaded holds once they are', async () =>
	{
		await fStart();
		let tmpFirst = await fGet('Authenticate/pat/right');
		let tmpSecond = await fGet('Authenticate/pat/right');
		await fStop();
		_Pool.trouble = () => ({ Fail: new Error('connection refused') });
		let tmpServer = await fStart({ ConfirmTimeoutMS: 50, RetryMS: 20 });
		libAssert.strictEqual((await fGet('Deauthenticate', tmpFirst.Cookie)).Body.LoggedIn, false);
		_Pool.trouble = null;
		await tmpServer.OratorSessionStore.flush();
		libAssert.strictEqual((await fGet('CheckSession', tmpFirst.Cookie)).Body.LoggedIn, false);
		libAssert.strictEqual((await fGet('CheckSession', tmpSecond.Cookie)).Body.LoggedIn, true);
		await fStop();
		await fStart();
		libAssert.strictEqual((await fGet('CheckSession', tmpFirst.Cookie)).Body.LoggedIn, false);
	});

	test('with PostgreSQL down, people can still sign in and out', async () =>
	{
		await fStart({ ConfirmTimeoutMS: 100, RetryMS: 20 });
		_Pool.trouble = () => ({ Fail: new Error('connection refused') });
		let tmpSignIn = await fGet('Authenticate/pat/right');
		libAssert.strictEqual((await fGet('CheckSession', tmpSignIn.Cookie)).Body.LoggedIn, true);
		libAssert.strictEqual((await fGet('Deauthenticate', tmpSignIn.Cookie)).Body.LoggedIn, false);
		libAssert.strictEqual((await fGet('CheckSession', tmpSignIn.Cookie)).Body.LoggedIn, false);
		_Pool.trouble = null;
	});
});
