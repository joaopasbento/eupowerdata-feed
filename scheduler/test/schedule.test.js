// Tests for the turns of the Cron Trigger that start the daily, weekly and
// monthly workflows besides fetch.yml. No network: fetch is replaced.
//
// Run from this folder:  npm test

import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import { afterEach, test } from 'node:test';

import worker, { OTHER_WORKFLOWS, cronMatches, dueWorkflows } from '../src/index.js';

const ENV = {
	GITHUB_TOKEN: 'not-a-real-token',
	GITHUB_REPOSITORY: 'joaopasbento/eupowerdata-feed',
	WORKFLOW_FILE: 'fetch.yml',
	GIT_REF: 'main',
	CHECK_AFTER_SECONDS: '0',
};
const realFetch = globalThis.fetch;
const at = (text) => Date.parse(`${text}Z`);       // a turn, in UTC

afterEach(() => {
	globalThis.fetch = realFetch;
});

test('a turn that only starts fetch.yml', () => {
	// Wednesday 2 Dec 2026: none of the others is due at these turns.
	for (const turn of ['2026-12-02T00:07', '2026-12-02T03:52', '2026-12-02T09:37', '2026-12-02T15:07',
		'2026-12-02T15:37', '2026-12-02T23:52']) {
		assert.deepEqual(dueWorkflows(at(turn)), [], turn);
	}
});

test('each daily workflow in the first turn after its time', () => {
	assert.deepEqual(dueWorkflows(at('2026-12-02T15:22')), ['price-history.yml']);   // 15:10
	assert.deepEqual(dueWorkflows(at('2026-12-02T09:52')), ['records.yml']);         // 09:40
	assert.deepEqual(dueWorkflows(at('2026-12-02T04:07')), ['fetch-datacenters.yml']); // 04:00
	assert.deepEqual(dueWorkflows(at('2026-12-02T05:07')), []);                      // not a Monday
	assert.deepEqual(dueWorkflows(at('2026-12-02T05:37')), []);
});

test('on a Monday, the weekly ones too', () => {
	// Monday 7 Dec 2026.
	assert.deepEqual(dueWorkflows(at('2026-12-07T04:07')), ['fetch-datacenters.yml']);
	assert.deepEqual(dueWorkflows(at('2026-12-07T05:07')), ['fetch-transition.yml']);   // 05:00
	assert.deepEqual(dueWorkflows(at('2026-12-07T05:22')), []);
	assert.deepEqual(dueWorkflows(at('2026-12-07T05:37')), ['fetch-ember.yml']);        // 05:23
	assert.deepEqual(dueWorkflows(at('2026-12-08T05:07')), []);                         // Tuesday
});

test('on the 1st of the month, the monthly one too, across the change of month and year', () => {
	assert.deepEqual(dueWorkflows(at('2026-12-31T04:07')), ['fetch-datacenters.yml']);
	assert.deepEqual(dueWorkflows(at('2027-01-01T04:07')), ['fetch-datacenters.yml', 'fetch-capacity.yml']);
	assert.deepEqual(dueWorkflows(at('2027-01-02T04:07')), ['fetch-datacenters.yml']);
	// Monday 1 Feb 2027: a Monday and a 1st.
	assert.deepEqual(dueWorkflows(at('2027-02-01T04:07')), ['fetch-datacenters.yml', 'fetch-capacity.yml']);
	assert.deepEqual(dueWorkflows(at('2027-02-01T05:07')), ['fetch-transition.yml']);
	assert.deepEqual(dueWorkflows(at('2027-02-01T05:37')), ['fetch-ember.yml']);
});

test('over four weeks of turns, each workflow is started exactly as often as its cron is due', () => {
	const started = {};
	const first = at('2027-01-25T00:07');                 // a Monday; the 1st of February is in the span
	for (let turn = first; turn < first + 28 * 86400000; turn += 15 * 60000) {
		for (const workflow of dueWorkflows(turn)) {
			started[workflow] = (started[workflow] || []).concat(new Date(turn).toISOString().slice(0, 16));
		}
	}
	assert.equal(started['price-history.yml'].length, 28);
	assert.ok(started['price-history.yml'].every((t) => t.endsWith('T15:22')));
	assert.equal(started['records.yml'].length, 28);
	assert.ok(started['records.yml'].every((t) => t.endsWith('T09:52')));
	assert.equal(started['fetch-datacenters.yml'].length, 28);
	assert.deepEqual(started['fetch-transition.yml'],
		['2027-01-25T05:07', '2027-02-01T05:07', '2027-02-08T05:07', '2027-02-15T05:07']);
	assert.deepEqual(started['fetch-ember.yml'],
		['2027-01-25T05:37', '2027-02-01T05:37', '2027-02-08T05:37', '2027-02-15T05:37']);
	assert.deepEqual(started['fetch-capacity.yml'], ['2027-02-01T04:07']);
});

test('the crons of the Worker are the ones in the workflows', () => {
	for (const { workflow, cron } of OTHER_WORKFLOWS) {
		const text = readFileSync(new URL(`../../.github/workflows/${workflow}`, import.meta.url), 'utf8');
		const crons = [...text.matchAll(/^\s*- cron: '([^']+)'/gm)].map((m) => m[1]);
		assert.deepEqual(crons, [cron], workflow);
		// The reserve job comes first, on schedule runs only, and the job that does the work needs it, runs
		// unless it found the work done, and holds the concurrency group (the workflow does not).
		const reserve = /\n  reserve:\n    if: github\.event_name == 'schedule'\n[\s\S]*?\n      actions: read\n[\s\S]*?run: python3 skip_if_done\.py\n\n  ([\w-]+):\n    needs: reserve\n(?:    #.*\n)*    if: \$\{\{ !cancelled\(\) && needs\.reserve\.outputs\.done != 'true' \}\}\n(?:    #.*\n)*    concurrency:\n      group: ([\w-]+)\n      cancel-in-progress: false\n/.exec(text);
		assert.ok(reserve, `${workflow}: the reserve job or the job after it is not as it should be`);
		assert.equal(reserve[2], workflow.replace('.yml', ''));
		assert.doesNotMatch(text, /^concurrency:/m, `${workflow}: the concurrency group must be on the job`);
		assert.match(text, /CRON: \$\{\{ github\.event\.schedule \}\}/);
	}
});

test('cron fields as cron reads them', () => {
	const monday = new Date(Date.UTC(2026, 11, 7, 5, 0));
	assert.ok(cronMatches('0 5 * * 1', monday));
	assert.ok(cronMatches('0 5 * * 1-5', monday));
	assert.ok(cronMatches('*/15 5 * * *', monday));
	assert.ok(!cronMatches('0 5 * * 0,7', monday));
	assert.ok(cronMatches('0 5 * * 7', new Date(Date.UTC(2026, 11, 6, 5, 0))));   // 7 is Sunday too
	assert.ok(cronMatches('0 5 1 * 1', monday));                                   // day or weekday
	assert.throws(() => cronMatches('0 5 * *', monday), /five fields/);
	assert.throws(() => cronMatches('61 5 * * *', monday), /between 0 and 59/);
});

/** Replace fetch with one that answers each request by what it asks for, and records the calls. */
function github({ refuse = [], held = [] } = {}) {
	const calls = [];
	let next = 100;
	globalThis.fetch = async (url, options = {}) => {
		calls.push({ url, method: options.method || 'GET' });
		const dispatched = /\/actions\/workflows\/([^/]+)\/dispatches$/.exec(url);
		if (dispatched) {
			if (refuse.includes(dispatched[1])) {
				return new Response('{"message":"Bad credentials"}', { status: 401 });
			}
			const id = next++;
			return new Response(JSON.stringify({ workflow_run_id: id, html_url: `https://github.com/x/y/actions/runs/${id}` }),
				{ status: 200 });
		}
		const run = /\/actions\/runs\/(\d+)$/.exec(url);
		if (run) {
			return Response.json({ status: held.length ? 'queued' : 'in_progress' });
		}
		const going = /\/actions\/workflows\/([^/]+)\/runs\?status=in_progress/.exec(url);
		if (going) {
			return Response.json({ total_count: held.includes(going[1]) ? 0 : 1 });
		}
		return new Response('not found', { status: 404 });
	};
	return calls;
}

function quietly(lines) {
	const saved = { log: console.log, warn: console.warn, error: console.error };
	console.log = (line) => lines.push(line);
	console.warn = (line) => lines.push(`WARN ${line}`);
	console.error = (line) => lines.push(`ERROR ${line}`);
	return () => Object.assign(console, saved);
}

const dispatches = (calls) => calls.filter((c) => c.method === 'POST')
	.map((c) => /workflows\/([^/]+)\/dispatches/.exec(c.url)[1]);

test('a turn of the Cron Trigger starts fetch.yml alone, as before', async () => {
	const lines = [];
	const restore = quietly(lines);
	try {
		const calls = github();
		await worker.scheduled({ scheduledTime: at('2026-12-02T12:07') }, ENV, {});
		assert.deepEqual(dispatches(calls), ['fetch.yml']);
		assert.match(lines[0], /^Started fetch\.yml on main of joaopasbento\/eupowerdata-feed \(due 2026-12-02T12:07:00\.000Z, HTTP 200\)/);
	} finally {
		restore();
	}
});

test('the turn of 15:22 starts fetch.yml and price-history.yml, and looks at fetch.yml\'s run only', async () => {
	const lines = [];
	const restore = quietly(lines);
	try {
		const calls = github();
		await worker.scheduled({ scheduledTime: at('2026-12-02T15:22') }, ENV, {});
		assert.deepEqual(dispatches(calls), ['fetch.yml', 'price-history.yml']);
		assert.ok(lines.some((l) => /^Started price-history\.yml on main .*due 2026-12-02T15:22/.test(l)));
		assert.ok(lines.some((l) => /^Run 100 \(due .*\) two minutes on: it has started/.test(l)));
		assert.ok(!calls.some((c) => c.url.includes('/actions/runs/101')));   // the daily one is not looked at
		assert.ok(lines.every((l) => !/^Run 101/.test(l)));
	} finally {
		restore();
	}
});

test('a held run of fetch.yml is asked for again; the daily workflow is started once and not looked at', async () => {
	const lines = [];
	const restore = quietly(lines);
	try {
		const calls = github({ held: ['records.yml', 'fetch.yml'] });
		await worker.scheduled({ scheduledTime: at('2026-12-02T09:52') }, ENV, {});
		assert.deepEqual(dispatches(calls).sort(), ['fetch.yml', 'fetch.yml', 'records.yml']);
		assert.ok(!calls.some((c) => c.url.includes('/workflows/records.yml/runs')));
		assert.ok(lines.some((l) => /^WARN Run 100 \(due .*\) two minutes on: .* - asked again/.test(l)));
		assert.ok(lines.every((l) => !/^Run \d+ of /.test(l)));
	} finally {
		restore();
	}
});

test('a mistake in the table of the other workflows never stops fetch.yml', async () => {
	const lines = [];
	const restore = quietly(lines);
	const saved = OTHER_WORKFLOWS[0].cron;
	OTHER_WORKFLOWS[0].cron = '0 4 1 *';            // four fields
	try {
		const calls = github();
		await assert.rejects(worker.scheduled({ scheduledTime: at('2026-12-02T15:22') }, ENV, {}), /five fields/);
		assert.deepEqual(dispatches(calls), ['fetch.yml']);
		assert.ok(lines.some((l) => /^Started fetch\.yml/.test(l)));
		assert.ok(lines.some((l) => /^ERROR The other workflows of this turn could not be told/.test(l)));
	} finally {
		OTHER_WORKFLOWS[0].cron = saved;
		restore();
	}
});

test('when price-history.yml cannot be started, fetch.yml still is, and the turn shows as failed', async () => {
	const lines = [];
	const restore = quietly(lines);
	try {
		const calls = github({ refuse: ['price-history.yml'] });
		await assert.rejects(worker.scheduled({ scheduledTime: at('2026-12-02T15:22') }, ENV, {}), /Workflow not started/);
		assert.deepEqual(dispatches(calls), ['fetch.yml', 'price-history.yml']);
		assert.ok(lines.some((l) => /^Started fetch\.yml/.test(l)));
		assert.ok(lines.some((l) => /^Run 100 \(due .*\) two minutes on/.test(l)));   // fetch.yml looked at as always
		assert.ok(lines.some((l) => /^ERROR Workflow not started: .*HTTP 401.*\(price-history\.yml on main/.test(l)));
		assert.ok(lines.every((l) => !l.includes('not-a-real-token')));
	} finally {
		restore();
	}
});

test('when fetch.yml cannot be started, the daily workflow of the turn still is', async () => {
	const lines = [];
	const restore = quietly(lines);
	try {
		const calls = github({ refuse: ['fetch.yml'] });
		await assert.rejects(worker.scheduled({ scheduledTime: at('2026-12-02T15:22') }, ENV, {}), /Workflow not started/);
		assert.deepEqual(dispatches(calls), ['fetch.yml', 'price-history.yml']);
		assert.ok(lines.some((l) => /^Started price-history\.yml/.test(l)));
	} finally {
		restore();
	}
});
