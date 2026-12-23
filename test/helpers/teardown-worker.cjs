// SPDX-License-Identifier: Apache-2.0
// A worker that keeps native events arriving until it is stopped from outside.
'use strict';

const { parentPort, workerData } = require('node:worker_threads');
const { WebTransport } = require('../../dist/index.js');

const options = {
    serverCertificateHashes: [{ algorithm: 'sha-256', value: new Uint8Array(workerData.certHash) }],
};

/** The session ending is what this worker is for, and each loop learns of it by a rejection. */
const ended = () => undefined;

async function pump(session) {
    const incoming = session.datagrams.readable.getReader();
    const outgoing = session.datagrams.writable.getWriter();
    const stream = await session.createBidirectionalStream();
    const writer = stream.writable.getWriter();
    const reader = stream.readable.getReader();
    const every = async (step) => {
        for (;;) await step();
    };
    await Promise.all([
        every(() => outgoing.write(new Uint8Array(200))),
        every(() => incoming.read()),
        every(() => writer.write(new Uint8Array(4096))),
        every(() => reader.read()),
        every(() => session.getStats()),
    ]);
}

async function run() {
    for (;;) {
        const session = new WebTransport(workerData.url, options);
        session.closed.catch(ended);
        parentPort.postMessage('dialled');
        await session.ready.then(() => pump(session)).catch(ended);
        session.close();
    }
}

void run();
