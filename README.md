# Orator Session Store

A session store for [orator-authentication](https://github.com/fable-retold/orator-authentication). Sessions are read from memory and kept in PostgreSQL, so a restart or a deploy signs nobody out.

orator-authentication keeps its sessions in a `Map`, which is fast and is gone when the process ends. This takes the Map's place. A lookup is still a lookup in memory. Writes go to PostgreSQL behind the request.

```bash
npm install orator-session-store
```

It needs orator-authentication 1.5.0 or later, and PostgreSQL 9.6 or later.

## Using it

```javascript
// Keep session IDs out of the log: with this store, one works for as long as the session lasts
_Fable.serviceManager.instantiateServiceProvider('OratorAuthentication', { MaskSessionIDs: true });

_Fable.serviceManager.addServiceType('OratorSessionStore', require('orator-session-store'));
_Fable.serviceManager.instantiateServiceProvider('OratorSessionStore');

// Before the server listens
_Fable.OratorAuthentication.setSessionStore(_Fable.OratorSessionStore);
await _Fable.OratorSessionStore.start();
```

`start()` makes the table if it is missing and loads the sessions in it. It connects with the settings of the pool of `meadow-connection-postgresql` (`fable.MeadowPostgreSQLProvider`), so connect that first, or pass a `pg` Pool as the `Pool` option. With neither, it warns and keeps sessions in memory only.

The store opens connections of its own, three at most, and closes each after it has been idle for a while. It never takes one from the app's pool, so it cannot hold up a request, and a sign-out never waits behind the app's queries. Only the pool's options are copied. A schema or role set in the pool's `connect` event is not, so put it in the options, as in `options: '-c search_path=app'`.

`start()` never rejects. If PostgreSQL cannot be read, the server comes up with nobody signed in, the log says so, and the store tries again every `SaveIntervalMS`.

When the server shuts down, stop it first and then call `await _Fable.OratorSessionStore.stop()`, which saves what is left. If PostgreSQL does not answer, it gives up after `StopTimeoutMS` and logs what was not saved. Without `stop()`, a shutdown loses no more than a crash does.

## Options

Pass them when you instantiate it, or put them in `fable.settings.OratorSessionStore`. Options win.

| Option | Default | |
|---|---|---|
| `Pool` | Meadow's | A `pg` Pool to take the connection settings from |
| `Table` | `OratorSession` | The table's name |
| `SaveIntervalMS` | 60000 | How often to save the sessions that changed in place |
| `MaxAgeMS` | 0 | The longest a session lives from its sign-in, however much it is used. 0 is no limit |
| `ConfirmTimeoutMS` | 5000 | The longest a sign-out waits for PostgreSQL |
| `StopTimeoutMS` | 8000 | The longest `stop()` takes |
| `RetryMS` | 1000 | How long to wait before trying a failed sign-out again |
| `CallTimeoutMS` | 30000 | How long PostgreSQL has for one statement, connecting included |
| `PurgeIntervalMS` | 600000 | How often to delete the rows of ended sessions |
| `BatchSize` | 250 | The most sessions in one statement |

How long a session lasts is orator-authentication's setting (`SessionTTL` and `SlidingSession`). The store reads it from there.

## What is written, and when

- **A sign-in** is saved at once, and the person does not wait for it. Whatever is waiting goes in one statement, and one save runs at a time.
- **When a session was last used**, or any other change made to it in place, is saved every `SaveIntervalMS`. A session that did not change is not written.
- **A sign-out** is saved at once, and the answer waits for it. If PostgreSQL has not taken it after `ConfirmTimeoutMS`, the person is told they are signed out, which on this server they are, and the store tries again until it lands.
- **A session past its window** is dropped from memory and its row is deleted, whether or not its cookie comes back.

What a crash can lose: a sign-in in the moment before it is saved, so that person signs in again, and what changed in a session since the last `SaveIntervalMS`, such as when it was last used or a context switch. Call `set()` after a change that has to be saved at once. A sign-out that was confirmed is never lost.

With 20,000 sessions on a laptop, a flush with 60 sessions in use took under 0.1 seconds and one where all 20,000 had changed took 0.5 seconds. No other query waited more than 7 ms. Loading them all at a restart took 0.1 seconds.

A sign-out made while the saved sessions could not be loaded yet is kept too, and ends the session in the table once PostgreSQL answers.

## What is in the table

| Column | |
|---|---|
| `SessionHash` | The SHA-256 of the session ID, in hex |
| `SessionJSON` | The session, without its ID. Empty once it has ended |
| `CreatedAt`, `LastAccess` | Milliseconds since 1970, from the session |
| `Stamp` | The order of the writes. A save never changes a row with a higher one |
| `Revoked` | True once the session has ended |

The session ID is the cookie. Whoever has it is signed in, so the store writes it neither to the table nor to the log. If the ID turns up elsewhere in a session it is left out of the saved copy, and a session that cannot be saved without it stays in memory only. orator-authentication does log it, at every sign-in and sign-out, unless `MaskSessionIDs` is on.

The rest of the session is in the table as it is. That includes `OAuthTokens`, if people sign in through OAuth, so treat the table as you would a table of tokens.

To see who has sessions:

```sql
SELECT substring("SessionJSON" from '"IDUser":([0-9]+)') AS "IDUser", count(*), to_timestamp(max("LastAccess") / 1000) AS "LastUsed"
FROM "OratorSession" WHERE NOT "Revoked" GROUP BY 1 ORDER BY 2 DESC;
```

To end a session by hand, set `Revoked` to true. The server notices when it next saves the session, so it ends within `SaveIntervalMS` of its next use. Restart the server to end it at once. Deleting the row does not end it: the server still holds the session, and saves it again when it is next used.

The row of an ended session stays until the session would have run out anyway, and at least a day.

## Moving from another store

`importSessions()` takes over the sessions another store kept, so the move signs nobody out. Call it after `start()`:

```javascript
let tmpCount = await _Fable.OratorSessionStore.importSessions([ { SessionID: 'the raw ID', Session: { ... } } ]);
```

If the other store kept only the SHA-256 of the ID, pass that in hex as `SessionHash` instead of `SessionID`. Sessions past their window are left out. It rejects if PostgreSQL does not take them, so remove the old ones only after it resolves.

If reading the old sessions can fail too, pass a function that returns a promise for them instead of the list. After a failed import, sign-outs are kept for sessions the store does not know, so nobody who signs out in the meantime is brought back by the next try. Doing it twice is safe: a session that has ended here since is not brought back.

## One process per table

Each process holds its own sessions, so two processes on one table would not see each other's sign-ins and sign-outs until they restart. Running several needs the store to read the table when it does not know a session, and to hear about sign-outs from the others. It does neither yet.

## Tests

```bash
npm test
```

Every test runs on a stand-in for PostgreSQL. To run them on a real one as well, give it a user who can make schemas and roles. They work in a schema of their own and drop it afterwards:

```bash
ORATOR_SESSION_STORE_TEST_URL=postgres://user@127.0.0.1:5432/postgres npm test
```
