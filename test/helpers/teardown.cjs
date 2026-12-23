// SPDX-License-Identifier: Apache-2.0
// Stops workers while native events arrive in them. Runs as a process of its own, because the
// fault it looks for ends the whole process, and prints one JSON line when it is still there.
'use strict';

const { readdirSync, readFileSync } = require('node:fs');
const { join } = require('node:path');
const { Worker } = require('node:worker_threads');
const { WebTransportServer } = require('../../dist/index.js');

const [scenario, cert, key, certHash] = process.argv.slice(2);
const ROUNDS = 12;
const WORKERS = 8;
const pause = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

/** Native threads of this process by name, or none where the system does not list them. */
function nativeThreads() {
    if (process.platform !== 'linux') return 0;
    return readdirSync('/proc/self/task').filter((id) => {
        try {
            return readFileSync(`/proc/self/task/${id}/comm`, 'utf8').startsWith('rwt-driver');
        } catch {
            // The thread ended between the listing and the read.
            return false;
        }
    }).length;
}

function openFiles() {
    return process.platform === 'linux' ? readdirSync('/proc/self/fd').length : 0;
}

/** An echo server that knows how many of its sessions are open. */
async function serve() {
    const open = new Set();
    const server = new WebTransportServer({ port: 0, host: '127.0.0.1', cert, key });
    await server.ready;
    let accepted = 0;
    const ended = () => undefined;
    void (async () => {
        for await (const session of server.incomingSessions) {
            accepted += 1;
            open.add(session);
            const forget = () => open.delete(session);
            session.closed.then(forget, forget);
            session.ready.catch(ended);
            session.datagrams.readable.pipeTo(session.datagrams.writable).catch(ended);
            void (async () => {
                for await (const stream of session.incomingBidirectionalStreams) {
                    stream.readable.pipeTo(stream.writable).catch(ended);
                }
            })().catch(ended);
        }
    })();
    return { server, open, accepted: () => accepted };
}

/** Stops a worker inside the very callback that delivers its event. */
async function interrupt(url) {
    const held = new Worker(
        `const { parentPort, workerData } = require('node:worker_threads');
         const native = require(workerData.addon);
         globalThis.held = native.connect(workerData.url, [], true, null, [], [], [], () => {
             parentPort.postMessage('inside');
             for (;;);
         });
         setInterval(() => undefined, 1000);`,
        {
            eval: true,
            workerData: {
                url,
                addon: join(
                    __dirname,
                    `../../prebuilds/${process.platform}-${process.arch}/rwebtransport.node`,
                ),
            },
        },
    );
    await new Promise((resolve) => held.once('message', resolve));
    await held.terminate();
}

async function main() {
    const peer = await serve();
    const live = `https://127.0.0.1:${peer.server.port}/echo`;
    // Nothing listens on port 1.
    const url = scenario === 'absent' ? 'https://127.0.0.1:1/echo' : live;
    const pin =
        scenario === 'refused' ? new Array(32).fill(0) : Array.from(Buffer.from(certHash, 'hex'));
    await interrupt(live);
    const files = [];
    for (let round = 0; round < ROUNDS; round += 1) {
        await Promise.all(
            Array.from({ length: WORKERS }, async (_, index) => {
                const worker = new Worker(join(__dirname, 'teardown-worker.cjs'), {
                    workerData: { url, certHash: pin },
                });
                // Every fourth is stopped at any moment of its start, the others after a dial.
                if (index % 4 !== 0) {
                    await new Promise((resolve) => worker.once('message', resolve));
                }
                await pause(Math.random() * 120);
                await worker.terminate();
            }),
        );
        files.push(openFiles());
    }
    // A thread that was joined can stay listed for a moment, and the peer reads a close when it
    // arrives. What never ends keeps this waiting until the test's own limit.
    while (peer.open.size > 0 || nativeThreads() > 0) await pause(10);
    console.log(
        JSON.stringify({
            accepted: peer.accepted(),
            leakedFiles: files.at(-1) - files[0],
        }),
    );
    peer.server.close();
    await peer.server.closed;
}

void main();
