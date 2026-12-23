// SPDX-License-Identifier: Apache-2.0
//! Worker threads that are stopped while native events arrive in them. The addon must drop what
//! nobody can receive any more, close what the worker had open, and leave the process alone.

import { execFile } from 'node:child_process';
import { dirname, join } from 'node:path';
import { fileURLToPath } from 'node:url';
import { promisify } from 'node:util';

import { describe, expect, it } from 'vitest';

import { certHash } from './helpers/echo-server.js';

const ROOT = join(dirname(fileURLToPath(import.meta.url)), '..');
const FIXTURES = join(ROOT, 'test', 'fixtures');
const run = promisify(execFile);
/** Workers stopped per round. Files kept open by each would add up to many times this. */
const ONE_ROUND = 8;

interface TeardownReport {
    readonly accepted: number;
    readonly leakedFiles: number;
}

async function teardown(scenario: 'present' | 'absent' | 'refused'): Promise<TeardownReport> {
    const { stdout } = await run(process.execPath, [
        join(ROOT, 'test', 'helpers', 'teardown.cjs'),
        scenario,
        join(FIXTURES, 'cert.pem'),
        join(FIXTURES, 'key.pem'),
        Buffer.from(certHash()).toString('hex'),
    ]);
    return JSON.parse(stdout) as TeardownReport;
}

describe('workers stopped while events arrive', () => {
    it('survives, and closes every session on the peer', async () => {
        const report = await teardown('present');
        expect(report.accepted).toBeGreaterThan(0);
        expect(report.leakedFiles).toBeLessThan(ONE_ROUND);
    }, 120_000);

    it.each(['absent', 'refused'] as const)(
        'survives when the peer is %s',
        async (scenario) => {
            const report = await teardown(scenario);
            expect(report.leakedFiles).toBeLessThan(ONE_ROUND);
        },
        120_000,
    );

    it('still reports an exception thrown in an event callback of a running thread', async () => {
        const addon = join(ROOT, 'prebuilds', `${process.platform}-${process.arch}`);
        const script = `
            const native = require(process.argv[1]);
            process.once('unhandledRejection', (error) => {
                console.log(error.message);
                process.exit(0);
            });
            globalThis.held = native.connect('https://127.0.0.1:1/', [], true, null, [], [], [], () => {
                throw new Error('from the callback');
            });
            native.closeSession(globalThis.held, 0, new Uint8Array());
        `;
        const { stdout } = await run(process.execPath, [
            '-e',
            script,
            join(addon, 'rwebtransport.node'),
        ]);
        expect(stdout.trim()).toBe('from the callback');
    });
});
